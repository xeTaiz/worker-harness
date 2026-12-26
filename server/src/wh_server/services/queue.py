"""Queue boards, ETA forecasts, the job board and audited reordering (CONTRACTS §4.4, ARCHITECTURE §9).

Every forecast (QueueBoard ETAs, reorder previews, the per-GPU job board) comes
from the one pure projection in ``board_projection``. Reorders are two-step: a
preview binds actor, worker revision and the forecast delays it causes; a commit
by the same actor within 60 s at the same revision applies it and records the
change with its impacts.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

from ..auth.principal import Principal
from ..database import Conn, Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import groups as groups_repo
from ..repos import jobs as jobs_repo
from ..repos import queue as queue_repo
from ..repos import worker_updates as updates_repo
from ..repos import workers as workers_repo
from . import board_projection as projection
from . import dispatch, gpu_eligibility
from . import jobs as jobs_service
from . import workers as workers_service

PREVIEW_TTL_SECONDS = 60.0
BOARD_STATES = ("queued", "starting", "running", "stopping")

# ── Snapshot of one worker ────────────────────────────────────────────

@dataclass(frozen=True)
class Snapshot:
    worker: Row
    revision: int
    active: list[Row]
    queued: list[Row]
    resources: projection.Resources
    running: list[projection.RunningClaim]
    # ``waiting``/``installing`` while an image update keeps the queue from starting.
    worker_update: str | None

    def project(self, now: float, order: list[Row] | None = None) -> dict[str, projection.Placement]:
        """Placements of the active jobs and of ``order`` (default: the current queue)."""
        pending = projection.pending_requests(self.queued if order is None else order)
        return projection.project(now, self.resources, self.running, pending)

async def snapshot(conn: Conn, worker: Row) -> Snapshot:
    jobs = await jobs_repo.list_worker_jobs(conn, worker["id"], BOARD_STATES)
    started = [job for job in jobs if job["state"] != "queued"]
    active = [job for job in started if job["gpu_count"] > 0]
    queued = [job for job in jobs if job["state"] == "queued"]
    worker_update = await updates_repo.hold_state(conn, worker["id"])
    indices = gpu_eligibility.reported_indices(worker)
    allocated = {index for job in active for index in job["gpu_indices"]}
    paired_uuids = await dispatch.paired_claimed_gpu_uuids(conn, worker)
    usable = {
        gpu["index"]
        for gpu in worker["gpus"]
        if gpu_eligibility.gpu_usable(gpu, allocated, preemptible_uuids=paired_uuids)
    }
    # A GPU neither claimed by a harness job nor usable (busy outside the harness,
    # held by a paired worker, unknown activity, no UUID) cannot be dispatched to: it frees at an assumed time.
    external = frozenset(index for index in indices if index not in allocated and index not in usable)
    running = [
        projection.RunningClaim(
            job["id"], tuple(job["gpu_indices"]), job["started_at"] or job["created_at"], job["expected_seconds"]
        )
        for job in started
    ]
    return Snapshot(
        worker=worker,
        revision=worker["queue_revision"],
        active=active,
        queued=queued,
        resources=projection.Resources(
            worker["status"] != "offline", tuple(indices), external, held=worker_update is not None
        ),
        running=running,
        worker_update=worker_update,
    )

def _entry(job: Row, position: int | None, eta: float | None, eta_assumed: bool,
           viewer_id: str | None) -> dict[str, Any]:
    mine = viewer_id is not None and job["owner_user_id"] == viewer_id
    entry: dict[str, Any] = {
        "job_id": job["id"],
        "position": position,
        "owner": {"username": job["owner_username"]},
        "name": job["name"],
        "gpu_count": job["gpu_count"],
        **jobs_service.resource_view(job),
        "expected_seconds": job["expected_seconds"],
        "eta_start": eta,
        "eta_assumed": eta_assumed,
        "state": job["state"],
        "mine": mine,
    }
    if mine:
        entry["command"] = job["command"]
    return entry

def board_of(snap: Snapshot, *, now: float, viewer_id: str | None) -> dict[str, Any]:
    """QueueBoard; ETAs come from the same projection as the job board. Only the
    viewer's own entries carry a command."""
    placements = snap.project(now)
    entries = [_entry(job, None, job["started_at"], False, viewer_id) for job in snap.active]
    for job in snap.queued:
        placement = placements[job["id"]]
        eta = None if placement.blocked else placement.start
        entries.append(_entry(job, job["queue_position"], eta, placement.start_assumed, viewer_id))
    return {
        "worker_id": snap.worker["id"],
        "revision": snap.revision,
        "worker_update": snap.worker_update,
        "entries": entries,
    }

async def _visible_worker_row(conn: Conn, principal: Principal, worker_id: str) -> Row:
    row = await workers_repo.get_worker(conn, worker_id)
    if row is None or not await workers_service.is_visible(conn, principal, row):
        raise not_found("worker")
    return row

async def get_board(deps: Deps, principal: Principal, worker_id: str) -> dict[str, Any]:
    worker = await _visible_worker_row(deps.db, principal, worker_id)
    return board_of(await snapshot(deps.db, worker), now=deps.clock(), viewer_id=principal.user_id)

# ── Job board (per-GPU timeline) ──────────────────────────────────────

def _new_job(now: float, snap: Snapshot, pending: list[projection.PendingRequest],
             indices: tuple[int, ...]) -> dict[str, Any]:
    new = projection.new_job(now, snap.resources, snap.running, pending, indices)
    return {"tail_start": new.tail_start, "head_start": new.head_start, "assumed": new.assumed}

def _gpu_entry(now: float, gpu: dict[str, Any], snap: Snapshot,
               pending: list[projection.PendingRequest]) -> dict[str, Any]:
    allocated = {index for claim in snap.running for index in claim.gpu_indices}
    external_busy = gpu["index"] in snap.resources.external_busy
    return {
        "index": gpu["index"],
        "uuid": gpu.get("uuid"),
        "name": gpu.get("name"),
        "memory_total_mb": gpu.get("memory_total_mb"),
        "memory_nominal_gb": projection.nominal_gb(gpu.get("memory_total_mb")),
        "vram_class": projection.vram_class(gpu.get("memory_total_mb")),
        "usable": (not external_busy) and gpu_eligibility.gpu_usable(gpu, allocated),
        "external_busy": external_busy,
        "new_job": _new_job(now, snap, pending, (gpu["index"],)),
    }

def _new_jobs(now: float, gpus: list[dict[str, Any]], snap: Snapshot,
              pending: list[projection.PendingRequest]) -> list[dict[str, Any]]:
    """One new-job projection per distinct (GPU model, VRAM class), restricted to those GPUs."""
    classes: dict[tuple[str | None, str], list[int]] = {}
    for gpu in gpus:
        key = (gpu["name"], gpu["vram_class"])
        classes.setdefault(key, []).append(gpu["index"])
    return [{"gpu_name": name, "vram_class": vram, **_new_job(now, snap, pending, tuple(indices))}
            for (name, vram), indices in classes.items()]

def _delay(rows: list[Row]) -> dict[str, Any]:
    return {
        "total_seconds": round(sum(row["delay_seconds"] for row in rows)),
        "moved_ahead": [
            {"username": row["actor_username"], "moves": row["moves"], "delay_seconds": round(row["delay_seconds"])}
            for row in rows
        ],
    }

def _board_job(job: Row, placement: projection.Placement, delays: list[Row], viewer_id: str | None) -> dict[str, Any]:
    expected = job["expected_seconds"]
    return {
        "job_id": job["id"],
        "owner": {"username": job["owner_username"]},
        "name": job["name"],
        "priority": job["priority"],
        "gpu_count": job["gpu_count"],
        **jobs_service.resource_view(job),
        "gpu_indices": list(placement.gpu_indices),
        "state": job["state"],
        "queue_position": job["queue_position"],
        "start": placement.start,
        "end": placement.end,
        "start_assumed": placement.start_assumed,
        "end_assumed": placement.end_assumed,
        "expected_seconds": round(expected) if expected is not None else None,
        "mine": viewer_id is not None and job["owner_user_id"] == viewer_id,
        "delay": _delay(delays),
    }

async def job_board(deps: Deps, principal: Principal | None) -> dict[str, Any]:
    """Per-GPU timeline of every board worker the caller may see (CONTRACTS §4.4 ``GET /board``).
    Anonymous callers see shared/named workers only, never ``mine`` or ``can_reorder``."""
    now = deps.clock()
    viewer_id = principal.user_id if principal else None
    listed = await queue_repo.list_board_workers(
        deps.db, user_id=viewer_id, all_workers=principal is not None and principal.is_admin
    )
    snaps = [await snapshot(deps.db, worker) for worker in listed]
    job_ids = [job["id"] for snap in snaps for job in (*snap.active, *snap.queued)]
    delays: dict[str, list[Row]] = {}
    for row in await queue_repo.list_delays_by_actor(deps.db, job_ids):
        delays.setdefault(row["job_id"], []).append(row)
    workers = []
    for worker, snap in zip(listed, snaps, strict=True):
        placements = snap.project(now)
        pending = projection.pending_requests(snap.queued)
        gpus = [_gpu_entry(now, gpu, snap, pending) for gpu in worker["gpus"] if isinstance(gpu.get("index"), int)]
        workers.append({
            "id": worker["id"],
            "name": worker["name"],
            "kind": worker["kind"],
            "group": {"id": worker["group_id"], "name": worker["group_name"], "kind": worker["group_kind"]},
            "status": worker["status"],
            "worker_update": snap.worker_update,
            "revision": snap.revision,
            "can_reorder": principal is not None
            and await workers_service.can_reorder(deps.db, principal, worker["id"]),
            "gpus": gpus,
            "jobs": [
                _board_job(job, placements[job["id"]], delays.get(job["id"], []), viewer_id)
                for job in (*snap.active, *snap.queued)
            ],
            "new_job": _new_jobs(now, gpus, snap, pending),
        })
    return {
        "generated_at": now,
        "assumed_seconds": projection.ASSUMED_SECONDS,
        "horizon_seconds": projection.HORIZON_SECONDS,
        "workers": workers,
    }

# ── Preview / commit ──────────────────────────────────────────────────

def _impacts(snap: Snapshot, order: list[Row], now: float) -> list[dict[str, Any]]:
    before = snap.project(now)
    after = snap.project(now, order)
    owners = {job["id"]: job["owner_username"] for job in snap.queued}
    delays = projection.start_delays(before, after, [job["id"] for job in snap.queued])
    return [
        {"job_id": job_id, "owner": {"username": owners[job_id]}, "delay_seconds": delay}
        for job_id, delay in delays.items()
        if delay
    ]

def _reordered(queued: list[Row], job_id: str, to_position: int) -> list[Row]:
    moving = next(job for job in queued if job["id"] == job_id)
    rest = [job for job in queued if job["id"] != job_id]
    rest.insert(to_position - 1, moving)
    return rest

async def preview_move(
    deps: Deps, principal: Principal, worker_id: str, *, job_id: str, to_position: int
) -> dict[str, Any]:
    worker = await _visible_worker_row(deps.db, principal, worker_id)
    if not await workers_service.can_reorder(deps.db, principal, worker_id):
        raise ApiError(403, "REORDER_FORBIDDEN", "only the worker owner may reorder this queue")
    snap = await snapshot(deps.db, worker)
    current = next((job for job in snap.queued if job["id"] == job_id), None)
    if current is None:
        raise not_found("queued job")
    if not 1 <= to_position <= len(snap.queued):
        raise ApiError(422, "INVALID_POSITION", f"to_position must be between 1 and {len(snap.queued)}")
    now = deps.clock()
    from_position = snap.queued.index(current) + 1
    impacts = _impacts(snap, _reordered(snap.queued, job_id, to_position), now)
    preview = {
        "id": str(uuid.uuid4()),
        "worker_id": worker_id,
        "actor_user_id": principal.user_id,
        "actor_id": principal.actor_id,
        "job_id": job_id,
        "from_position": from_position,
        "to_position": to_position,
        "revision": snap.revision,
        "impacts": impacts,
        "created_at": now,
        "expires_at": now + PREVIEW_TTL_SECONDS,
    }
    async with deps.db.transaction() as tx:
        await queue_repo.insert_preview(tx, preview)
    return {
        "preview_id": preview["id"],
        "worker_id": worker_id,
        "job_id": job_id,
        "from_position": from_position,
        "to_position": to_position,
        "revision": snap.revision,
        "impacts": impacts,
        "expires_at": preview["expires_at"],
    }

async def commit_move(deps: Deps, principal: Principal, worker_id: str, preview_id: str) -> dict[str, Any]:
    await _visible_worker_row(deps.db, principal, worker_id)
    now = deps.clock()
    async with deps.db.transaction() as tx:
        preview = await queue_repo.get_preview(tx, preview_id)
        if preview is None or preview["worker_id"] != worker_id:
            raise not_found("preview")
        if preview["actor_id"] != principal.actor_id:
            raise ApiError(403, "PREVIEW_ACTOR_MISMATCH", "previews can only be committed by their creator")
        if preview["committed_at"] is not None:
            raise ApiError(409, "PREVIEW_COMMITTED", "this preview was already committed")
        if now > preview["expires_at"]:
            raise ApiError(409, "PREVIEW_EXPIRED", "preview expired; preview the move again")
        if not await workers_service.can_reorder(tx, principal, worker_id):
            raise ApiError(403, "REORDER_FORBIDDEN", "only the worker owner may reorder this queue")
        if await queue_repo.get_revision(tx, worker_id) != preview["revision"]:
            raise ApiError(409, "QUEUE_CHANGED", "the queue changed since the preview; preview again")
        queued = await jobs_repo.list_worker_jobs(tx, worker_id, ("queued",))
        order = _reordered(queued, preview["job_id"], preview["to_position"])
        await jobs_repo.set_queue_positions(tx, worker_id, [job["id"] for job in order])
        await queue_repo.bump_revision(tx, worker_id)
        await queue_repo.mark_preview_committed(tx, preview_id, now=now)
        await queue_repo.insert_change(
            tx,
            {
                "id": str(uuid.uuid4()),
                "worker_id": worker_id,
                "actor_user_id": principal.user_id,
                "actor_id": principal.actor_id,
                "job_id": preview["job_id"],
                "from_position": preview["from_position"],
                "to_position": preview["to_position"],
                "revision": preview["revision"] + 1,
                "created_at": now,
            },
            [(impact["job_id"], impact["delay_seconds"]) for impact in preview["impacts"]],
        )
    await dispatch.dispatch_worker(deps, worker_id)
    return await get_board(deps, principal, worker_id)

async def list_changes(
    deps: Deps, principal: Principal, *, worker_id: str | None, limit: int
) -> list[dict[str, Any]]:
    """Audit trail of reorders on workers the principal can see."""
    if worker_id is not None:
        worker_ids = [(await _visible_worker_row(deps.db, principal, worker_id))["id"]]
    elif principal.is_admin:
        worker_ids = [row["id"] for row in await workers_repo.list_workers(deps.db)]
    else:
        worker_ids = [row["id"] for row in await workers_repo.list_workers_visible_to_user(deps.db, principal.user_id)]
    changes = await queue_repo.list_changes(deps.db, worker_ids=worker_ids, limit=limit)
    impacts: dict[str, list[dict[str, Any]]] = {}
    for impact in await queue_repo.list_impacts(deps.db, [change["id"] for change in changes]):
        impacts.setdefault(impact["change_id"], []).append({
            "job_id": impact["job_id"],
            "owner": {"username": impact["owner_username"]},
            "delay_seconds": impact["delay_seconds"],
        })
    return [
        {
            "id": change["id"],
            "worker_id": change["worker_id"],
            "job_id": change["job_id"],
            "job_name": change["job_name"],
            "actor": {"username": change["actor_username"]},
            "from_position": change["from_position"],
            "to_position": change["to_position"],
            "revision": change["revision"],
            "created_at": change["created_at"],
            "impacts": impacts.get(change["id"], []),
        }
        for change in changes
    ]
