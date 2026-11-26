"""Queue boards, ETA forecasts and audited reordering (CONTRACTS §4.4, ARCHITECTURE §9).

The estimator is a pure strict-FIFO simulation (ported from the multi-user
branch): queued jobs are admitted in order on the lowest free GPU slots, a
head that cannot be forecast makes every later start unknown, and unknown
release times never imply free capacity. Reorders are two-step: a preview
binds actor, worker revision and the forecast delays it causes; a commit by
the same actor within 60 s at the same revision applies it and records the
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
from ..repos import workers as workers_repo
from . import dispatch, gpu_eligibility
from . import workers as workers_service

PREVIEW_TTL_SECONDS = 60.0
BOARD_STATES = ("queued", "starting", "running", "stopping")

# ── Estimator (pure) ──────────────────────────────────────────────────

@dataclass(frozen=True)
class RunningClaim:
    job_id: str
    gpu_slots: tuple[int, ...]
    started_at: float
    expected_seconds: float | None

@dataclass(frozen=True)
class PendingRequest:
    job_id: str
    gpu_count: int
    expected_seconds: float | None

@dataclass(frozen=True)
class Resources:
    online: bool
    gpu_count: int
    external_busy: frozenset[int] = frozenset()

def estimate_starts(
    now: float, resources: Resources, running: list[RunningClaim], pending: list[PendingRequest]
) -> dict[str, float | None]:
    """Forecast admission time per pending job (None = unknown) under strict FIFO.

    GPU slots are ``0..gpu_count-1``. A running claim releases its slots at
    ``started_at + expected_seconds``; without an estimate, or once overrun,
    the release is unknown. Slots busy outside harness jobs are unknown too.
    """
    releases: list[float | None] = [now] * resources.gpu_count
    for claim in running:
        finish: float | None = None
        if claim.expected_seconds is not None and claim.expected_seconds > 0:
            finish = claim.started_at + claim.expected_seconds
            if finish < now:
                finish = None
        for slot in claim.gpu_slots:
            if 0 <= slot < resources.gpu_count:
                releases[slot] = finish
    for slot in resources.external_busy:
        if 0 <= slot < resources.gpu_count:
            releases[slot] = None

    starts: dict[str, float | None] = {}
    admission = now
    blocked = False
    for request in pending:
        known = sorted(time for time in releases if time is not None)
        if (
            blocked
            or not resources.online
            or request.gpu_count > resources.gpu_count
            or request.gpu_count > len(known)
        ):
            starts[request.job_id] = None
            blocked = True
            continue
        start = max(admission, known[request.gpu_count - 1] if request.gpu_count else now)
        slots = [slot for slot, time in enumerate(releases) if time is not None and time <= start]
        finish = start + request.expected_seconds if request.expected_seconds else None
        for slot in slots[: request.gpu_count]:
            releases[slot] = finish
        starts[request.job_id] = start
        admission = start
    return starts

def start_delays(
    before: dict[str, float | None], after: dict[str, float | None], job_ids: list[str]
) -> dict[str, float | None]:
    """Signed admission-time change per job; None when either forecast is unknown."""
    result: dict[str, float | None] = {}
    for job_id in job_ids:
        start_before, start_after = before.get(job_id), after.get(job_id)
        result[job_id] = (
            start_after - start_before if start_before is not None and start_after is not None else None
        )
    return result

# ── Snapshot of one worker ────────────────────────────────────────────

@dataclass(frozen=True)
class Snapshot:
    worker: Row
    revision: int
    active: list[Row]
    queued: list[Row]
    resources: Resources
    running: list[RunningClaim]

def _pending(rows: list[Row]) -> list[PendingRequest]:
    return [PendingRequest(row["id"], row["gpu_count"], row["expected_seconds"]) for row in rows]

async def snapshot(conn: Conn, worker: Row) -> Snapshot:
    jobs = await jobs_repo.list_worker_jobs(conn, worker["id"], BOARD_STATES)
    active = [job for job in jobs if job["state"] != "queued" and job["gpu_count"] > 0]
    queued = [job for job in jobs if job["state"] == "queued"]
    indices = gpu_eligibility.reported_indices(worker)
    slot_of = {index: slot for slot, index in enumerate(indices)}
    allocated = {index for job in active for index in job["gpu_indices"]}
    usable = set(gpu_eligibility.usable_indices(worker, allocated))
    # A GPU neither claimed by a harness job nor usable (busy outside the harness,
    # unknown activity, no UUID) has an unknown release time: same rule as dispatch.
    external = frozenset(slot_of[index] for index in indices if index not in allocated and index not in usable)
    running = [
        RunningClaim(
            job["id"],
            tuple(slot_of[index] for index in job["gpu_indices"] if index in slot_of),
            job["started_at"] or job["created_at"],
            job["expected_seconds"],
        )
        for job in active
    ]
    return Snapshot(
        worker=worker,
        revision=worker["queue_revision"],
        active=active,
        queued=queued,
        resources=Resources(worker["status"] != "offline", len(indices), external),
        running=running,
    )

def _entry(job: Row, position: int | None, eta: float | None, viewer_id: str | None) -> dict[str, Any]:
    mine = viewer_id is not None and job["owner_user_id"] == viewer_id
    entry: dict[str, Any] = {
        "job_id": job["id"],
        "position": position,
        "owner": {"username": job["owner_username"]},
        "name": job["name"],
        "gpu_count": job["gpu_count"],
        "expected_seconds": job["expected_seconds"],
        "eta_start": eta,
        "state": job["state"],
        "mine": mine,
    }
    if mine:
        entry["command"] = job["command"]
    return entry

def board_of(snap: Snapshot, *, now: float, viewer_id: str | None) -> dict[str, Any]:
    """QueueBoard; only the viewer's own entries carry a command."""
    starts = estimate_starts(now, snap.resources, snap.running, _pending(snap.queued))
    entries = [_entry(job, None, job["started_at"], viewer_id) for job in snap.active]
    entries += [
        _entry(job, job["queue_position"], starts.get(job["id"]), viewer_id) for job in snap.queued
    ]
    return {"worker_id": snap.worker["id"], "revision": snap.revision, "entries": entries}

async def _visible_worker_row(conn: Conn, principal: Principal, worker_id: str) -> Row:
    row = await workers_repo.get_worker(conn, worker_id)
    if row is None or not (
        principal.is_admin or await groups_repo.is_member(conn, row["group_id"], principal.user_id)
    ):
        raise not_found("worker")
    return row

async def get_board(deps: Deps, principal: Principal, worker_id: str) -> dict[str, Any]:
    worker = await _visible_worker_row(deps.db, principal, worker_id)
    return board_of(await snapshot(deps.db, worker), now=deps.clock(), viewer_id=principal.user_id)

async def public_board(deps: Deps) -> list[dict[str, Any]]:
    """Redacted boards of shared/named workers (no commands, nobody is ``mine``)."""
    now = deps.clock()
    cards = []
    for listed in await queue_repo.list_board_workers(deps.db):
        worker = await workers_repo.get_worker(deps.db, listed["id"])
        if worker is None:
            continue
        cards.append({
            "worker": {
                "id": listed["id"],
                "name": listed["name"],
                "kind": listed["kind"],
                "group": {"id": listed["group_id"], "name": listed["group_name"], "kind": listed["group_kind"]},
            },
            "queue": board_of(await snapshot(deps.db, worker), now=now, viewer_id=None),
        })
    return cards

# ── Preview / commit ──────────────────────────────────────────────────

def _impacts(snap: Snapshot, order: list[Row], now: float) -> list[dict[str, Any]]:
    before = estimate_starts(now, snap.resources, snap.running, _pending(snap.queued))
    after = estimate_starts(now, snap.resources, snap.running, _pending(order))
    owners = {job["id"]: job["owner_username"] for job in snap.queued}
    delays = start_delays(before, after, [job["id"] for job in snap.queued])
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
        worker_ids = [row["id"] for row in await workers_repo.list_workers_in_user_groups(deps.db, principal.user_id)]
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
