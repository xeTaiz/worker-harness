"""Job lifecycle for users and peers (CONTRACTS §4.4): submit, list, edit, stop, logs.

Authority is server-derived: the owner is always the principal, visibility
comes from worker group membership, and only owners mutate their jobs
(admins read everything). ``gpu_count == 0`` launches at once; GPU jobs, and
every job while an image update of the worker is pending, join the tail of the
worker queue and start through ``dispatch``.

``gpus`` are indices for the caller and are stored as device UUIDs. The declared
minimums (``MINIMUMS``) are shown to everyone who sees the job in the queue.
Nothing in the server acts on them.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal
from ..database import Conn, IntegrityError, Row, Transaction
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import groups as groups_repo
from ..repos import jobs as jobs_repo
from ..repos import queue as queue_repo
from ..repos import worker_updates as updates_repo
from ..repos import workers as workers_repo
from . import dispatch, gpu_eligibility, runner_staging
from . import workers as workers_service

MAX_GPUS = 64
MINIMUMS = ("min_vram_gb", "min_ram_gb", "min_cpus")
Minimum = Annotated[float, Field(
    gt=0, allow_inf_nan=False,
    description="What the job needs at least (min_vram_gb: per GPU). Information for other users only: "
                "nothing is checked, reserved or limited.",
)]

class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    worker_id: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=200)
    command: str = Field(min_length=1, max_length=65536)
    gpu_count: int = Field(default=0, ge=0, le=MAX_GPUS)
    gpus: list[int] | None = Field(default=None, max_length=MAX_GPUS)
    min_vram_gb: Minimum | None = None
    min_ram_gb: Minimum | None = None
    min_cpus: Minimum | None = None
    cwd: str | None = Field(default=None, max_length=4096)
    expected_seconds: float | None = Field(default=None, gt=0)
    priority: Literal["low", "normal", "high"] = "normal"
    storages: list[str] = Field(default_factory=list, max_length=32)
    submission_key: str | None = Field(default=None, min_length=1, max_length=200)
    recipient: str | None = Field(default=None, min_length=1, max_length=200)

    @property
    def total_gpus(self) -> int:
        return self.gpu_count if self.gpus is None else len(self.gpus)

    def digest(self) -> str:
        """Identity of the request for idempotent replay (the key and recipient excluded).

        ``gpus`` and the minimums count only when they are set, so that a request without them
        has the digest that older servers stored for it.
        """
        unset = {name for name in ("gpus", *MINIMUMS) if getattr(self, name) is None}
        payload = self.model_dump(exclude={"submission_key", "recipient", *unset})
        payload["gpu_count"] = self.total_gpus
        return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()

class JobUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=200)
    expected_seconds: float | None = Field(default=None, gt=0)
    priority: Literal["low", "normal", "high"] | None = None
    # An explicit null clears these: any GPUs again, or no declared minimum.
    gpus: list[int] | None = Field(default=None, max_length=MAX_GPUS)
    min_vram_gb: Minimum | None = None
    min_ram_gb: Minimum | None = None
    min_cpus: Minimum | None = None

def resource_view(row: Row) -> dict[str, Any]:
    """The target GPUs and declared minimums, for everyone who may see the job in the queue."""
    return {"gpus": gpu_eligibility.target_indices(row), **{name: row[name] for name in MINIMUMS}}

def job_view(row: Row) -> dict[str, Any]:
    offline = row["state"] in jobs_repo.ACTIVE_STATES and row["worker_status"] == "offline"
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "owner": {"id": row["owner_user_id"], "username": row["owner_username"]},
        "name": row["name"],
        "command": row["command"],
        "cwd": row["cwd"],
        "gpu_count": row["gpu_count"],
        **resource_view(row),
        "gpu_indices": row["gpu_indices"],
        "state": row["state"],
        "queue_position": row["queue_position"],
        "priority": row["priority"],
        "expected_seconds": row["expected_seconds"],
        "submission_key": row["submission_key"],
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "exit_code": row["exit_code"],
        "stop_reason": row["stop_reason"],
        "preemptible": bool(row.get("preemptible", False)),
        "storages": list(row.get("storages") or []),
        "failure_reason": row.get("failure_reason"),
        "lease_id": row["lease_id"],
        "worker_offline_since": row["worker_last_heartbeat"] if offline else None,
        "worker_update": row["worker_update"] if row["state"] == "queued" else None,
    }

async def _view(conn: Conn, job_id: str) -> dict[str, Any]:
    row = await jobs_repo.get_job(conn, job_id)
    assert row is not None
    return job_view(row)

async def _visible_worker_row(conn: Conn, principal: Principal, worker_id: str) -> Row | None:
    row = await workers_repo.get_worker(conn, worker_id)
    if row is None:
        return None
    if await workers_service.is_visible(conn, principal, row):
        return row
    return None

def _check_gpus(gpus: list[int]) -> None:
    if not gpus or len(set(gpus)) != len(gpus):
        raise ApiError(422, "INVALID_GPUS", "gpus must be a non-empty list of different GPU indices")

def _check_min_vram(min_vram_gb: float | None, gpu_count: int) -> None:
    if min_vram_gb is not None and gpu_count == 0:
        raise ApiError(422, "INVALID_REQUIREMENTS", "min_vram_gb is per GPU, but the job uses no GPU")

def _target_uuids(worker_row: Row, gpus: list[int]) -> list[str]:
    uuids = gpu_eligibility.uuid_by_index(worker_row)
    unknown = [index for index in gpus if index not in uuids]
    if unknown:
        raise ApiError(
            422, "UNKNOWN_GPU",
            f"the worker does not report GPU {', '.join(map(str, unknown))}; "
            f"available: {', '.join(map(str, sorted(uuids))) or 'none'}",
        )
    return [uuids[index] for index in gpus]

# ── Submission ────────────────────────────────────────────────────────

async def _replay(conn: Conn, principal: Principal, req: JobCreate) -> dict[str, Any] | None:
    if req.submission_key is None:
        return None
    existing = await jobs_repo.get_by_submission_key(conn, principal.user_id, req.submission_key)
    if existing is None:
        return None
    if existing["submission_digest"] != req.digest():
        raise ApiError(409, "IDEMPOTENCY_CONFLICT", "submission_key was used for a different job")
    return job_view(existing)

async def submit_job(deps: Deps, principal: Principal, req: JobCreate) -> tuple[dict[str, Any], bool]:
    """Create (or replay) a job on a visible worker; returns (JobView, created)."""
    gpu_count = req.total_gpus
    if req.gpus is not None:
        _check_gpus(req.gpus)
        if "gpu_count" in req.model_fields_set and req.gpu_count != gpu_count:
            raise ApiError(
                422, "INVALID_GPUS", f"gpu_count is {req.gpu_count}, but gpus lists {gpu_count}; omit gpu_count"
            )
    _check_min_vram(req.min_vram_gb, gpu_count)
    replay = await _replay(deps.db, principal, req)
    if replay is not None:
        return replay, False
    worker_row = await _visible_worker_row(deps.db, principal, req.worker_id)
    if worker_row is None:
        raise not_found("worker")
    is_pool = worker_row["kind"] == "pool"
    clean_storages = list(dict.fromkeys(s.strip() for s in req.storages if s.strip()))
    if is_pool:
        if not worker_row.get("pool_enabled", True):
            raise ApiError(409, "POOL_DISABLED", "this pool worker is currently disabled by its owner")
        if not clean_storages:
            raise ApiError(422, "MISSING_STORAGE", "pool jobs must declare at least one required storage")
        observed = await workers_repo.list_worker_storages(deps.db, worker_row["id"])
        observed_names = {s["name"] for s in observed}
        missing = [name for name in clean_storages if name not in observed_names]
        if missing:
            raise ApiError(
                422,
                "MISSING_STORAGE",
                f"pool worker does not mount required storage(s): {', '.join(missing)}",
            )
    else:
        if clean_storages:
            raise ApiError(
                422,
                "STORAGES_POOL_ONLY",
                "storages restriction is only supported on pool workers",
            )
    targets = None if req.gpus is None else _target_uuids(worker_row, req.gpus)
    record = workers_service.record_of(worker_row)
    pool_paused = is_pool and bool(worker_row["environment"].get("pool_host", {}).get("owner_active"))
    job_id = str(uuid.uuid4())
    now = deps.clock()
    fields: dict[str, Any] = {
        "id": job_id,
        "owner_user_id": principal.user_id,
        "actor_id": principal.actor_id,
        "worker_id": worker_row["id"],
        "worker_name": worker_row["name"],
        "name": req.name,
        "command": req.command,
        "cwd": req.cwd,
        "gpu_count": gpu_count,
        "target_gpu_uuids": targets,
        "min_vram_gb": req.min_vram_gb,
        "min_ram_gb": req.min_ram_gb,
        "min_cpus": req.min_cpus,
        "gpu_indices": [],
        "priority": req.priority,
        "expected_seconds": req.expected_seconds,
        "preemptible": 1 if is_pool else 0,
        "storages": clean_storages,
        "submission_key": req.submission_key,
        "submission_digest": req.digest() if req.submission_key else None,
        "recipient": req.recipient,
        "created_at": now,
    }
    try:
        async with deps.db.transaction() as tx:
            # Decided in the transaction that inserts the job: an update is either requested first
            # and holds the job, or finds it ``starting`` and waits for it.
            held = await updates_repo.hold_state(tx, worker_row["id"]) is not None
            queue_job = gpu_count > 0 or pool_paused or held
            if queue_job:
                fields["state"] = "queued"
                fields["queue_position"] = await jobs_repo.queue_tail_position(tx, worker_row["id"]) + 1
                await queue_repo.bump_revision(tx, worker_row["id"])
            elif record is None or worker_row["status"] == "offline":
                raise ApiError(409, "WORKER_UNAVAILABLE", "CPU jobs start immediately; the worker is offline")
            else:
                fields.update(state="starting", launch_error=dispatch.NOT_LAUNCHED)
            await jobs_repo.insert_job(tx, fields)
    except IntegrityError:
        replay = await _replay(deps.db, principal, req)
        if replay is not None:
            return replay, False
        raise
    if not queue_job:
        dispatch.start_launches(deps, worker_row["id"], [job_id])
    else:
        if worker_row["kind"] == "personal" and gpu_count > 0 and not held:
            from . import reconcile
            queued = await jobs_repo.list_worker_jobs(deps.db, worker_row["id"], ("queued",))
            await reconcile.preempt_for_personal_worker(deps, worker_row, queued, wait=False)
        await dispatch.dispatch_worker(deps, worker_row["id"])
    await dispatch.wait_for_launch(deps, job_id)
    return await _view(deps.db, job_id), True


async def create_waiting_job(
    tx: Transaction,
    *,
    owner_user_id: str,
    actor_id: str,
    worker_id: str,
    lease_id: str,
    spec: dict[str, Any],
    now: float,
) -> str:
    """A lease's initial job, parked in ``waiting_for_worker`` until the worker registers."""
    worker_row = await workers_repo.get_worker(tx, worker_id)
    if worker_row is None:
        raise ValueError(f"worker {worker_id} does not exist")
    job_id = str(uuid.uuid4())
    await jobs_repo.insert_job(tx, {
        "id": job_id,
        "owner_user_id": owner_user_id,
        "actor_id": actor_id,
        "worker_id": worker_id,
        "worker_name": worker_row["name"],
        "lease_id": lease_id,
        "name": spec["name"],
        "command": spec["command"],
        "cwd": spec.get("cwd"),
        "gpu_count": int(spec.get("gpu_count") or 0),
        "gpu_indices": [],
        "expected_seconds": spec.get("expected_seconds"),
        "state": "waiting_for_worker",
        "created_at": now,
    })
    return job_id

async def on_worker_online(deps: Deps, worker_id: str) -> None:
    """After a registration: start waiting CPU jobs, enqueue waiting GPU jobs, dispatch the FIFO."""
    record = await workers_service.get_worker_record(deps.db, worker_id)
    worker_row = await workers_repo.get_worker(deps.db, worker_id)
    if record is None or worker_row is None or worker_row["status"] == "offline":
        return
    waiting = await jobs_repo.list_worker_jobs(deps.db, worker_id, ("waiting_for_worker",))
    to_launch: list[str] = []
    for job in waiting:
        async with deps.db.transaction() as tx:
            if job["gpu_count"] == 0:
                if await jobs_repo.transition(tx, job["id"], from_states=("waiting_for_worker",),
                                              fields={"state": "starting", "launch_error": dispatch.NOT_LAUNCHED}):
                    to_launch.append(job["id"])
            else:
                position = await jobs_repo.queue_tail_position(tx, worker_id) + 1
                if await jobs_repo.transition(tx, job["id"], from_states=("waiting_for_worker",),
                                              fields={"state": "queued", "queue_position": position}):
                    await queue_repo.bump_revision(tx, worker_id)
    dispatch.start_launches(deps, worker_id, to_launch)
    await dispatch.dispatch_worker(deps, worker_id)

async def stop_jobs_on_worker(deps: Deps, worker_id: str, reason: str) -> None:
    """Stop every unfinished job of a worker (lease end, worker removal)."""
    states = ("waiting_for_worker", "queued", "starting", "running", "stopping")
    for job in await jobs_repo.list_worker_jobs(deps.db, worker_id, states):
        await dispatch.request_stop(deps, job, reason)

# ── Reads and owner actions ───────────────────────────────────────────

async def list_jobs(
    deps: Deps, principal: Principal, *, all_users: bool, worker_id: str | None, state: str | None, limit: int
) -> list[dict[str, Any]]:
    owner = None if all_users and principal.is_admin else principal.user_id
    rows = await jobs_repo.list_jobs(deps.db, owner_user_id=owner, worker_id=worker_id, state=state, limit=limit)
    return [job_view(row) for row in rows]

async def readable_job(conn: Conn, principal: Principal, job_id: str) -> Row:
    """The job if the principal owns it or is an admin; 404 otherwise."""
    row = await jobs_repo.get_job(conn, job_id)
    if row is None or not (principal.is_admin or row["owner_user_id"] == principal.user_id):
        raise not_found("job")
    return row

JOB_ID_PREFIX = re.compile(r"[0-9a-f-]{8,35}")


async def resolve_job_id(conn: Conn, principal: Principal, ref: str) -> str:
    """The full id for a unique prefix among the caller's jobs (admins: all jobs).

    Anything else is returned as it is; the caller's lookup then answers 404.
    """
    if JOB_ID_PREFIX.fullmatch(ref) is None:
        return ref
    owner = None if principal.is_admin else principal.user_id
    ids = await jobs_repo.ids_with_prefix(conn, ref, owner_user_id=owner, limit=2)
    if len(ids) > 1 and ids[0] != ref:
        raise ApiError(409, "AMBIGUOUS_JOB_ID", f"several jobs start with {ref}; use more characters of the id")
    return ids[0] if ids else ref


async def _owned_job(conn: Conn, principal: Principal, job_id: str) -> Row:
    row = await jobs_repo.get_job(conn, job_id)
    if row is None or row["owner_user_id"] != principal.user_id:
        raise not_found("job")
    return row

async def get_job(deps: Deps, principal: Principal, job_id: str) -> dict[str, Any]:
    return job_view(await readable_job(deps.db, principal, job_id))

# Queued-job fields that feed the queue forecast; changing one invalidates reorder previews.
FORECAST_FIELDS = frozenset({"expected_seconds"})

async def update_job(deps: Deps, principal: Principal, job_id: str, req: JobUpdate) -> dict[str, Any]:
    """Edit a queued job; only the declared minimums can change until the job ends.

    A job that gets other target GPUs moves to the tail of the queue. Its old place could delay
    other jobs, and only a reorder shows such delays before they happen.
    """
    await _owned_job(deps.db, principal, job_id)
    fields = req.model_dump(exclude_unset=True)
    if any(value is None for name, value in fields.items() if name not in ("gpus", *MINIMUMS)):
        raise ApiError(422, "INVALID_UPDATE", "only gpus and the declared minimums can be cleared")
    retarget = "gpus" in fields
    gpus: list[int] | None = fields.pop("gpus", None)
    if gpus is not None:
        _check_gpus(gpus)
    async with deps.db.transaction() as tx:
        row = await jobs_repo.get_job(tx, job_id)
        assert row is not None
        if req.model_fields_set and req.model_fields_set <= set(MINIMUMS):
            if row["state"] in jobs_repo.TERMINAL_STATES:
                raise ApiError(409, "JOB_NOT_QUEUED", "a job that has ended cannot be edited")
        elif row["state"] != "queued":
            raise ApiError(
                409, "JOB_NOT_QUEUED", "only the declared minimums of a job that is not queued can be edited"
            )
        _check_min_vram(fields.get("min_vram_gb"), row["gpu_count"])
        if retarget:
            if row["gpu_count"] == 0:
                raise ApiError(422, "INVALID_GPUS", "the job uses no GPU")
            targets = None
            if gpus is not None:
                worker_row = await workers_repo.get_worker(tx, row["worker_id"])
                assert worker_row is not None
                targets = _target_uuids(worker_row, gpus)
            retarget = targets != row["target_gpu_uuids"]
            if retarget:
                fields.update(target_gpu_uuids=targets, gpu_count=len(targets) if targets else row["gpu_count"])
        if fields:
            await jobs_repo.update_job(tx, job_id, fields)
        if retarget:
            queued = await jobs_repo.list_worker_jobs(tx, row["worker_id"], ("queued",))
            order = [job["id"] for job in queued if job["id"] != job_id]
            await jobs_repo.set_queue_positions(tx, row["worker_id"], [*order, job_id])
        if retarget or any(row[name] != fields[name] for name in FORECAST_FIELDS & fields.keys()):
            await queue_repo.bump_revision(tx, row["worker_id"])
    if retarget:
        await dispatch.dispatch_worker(deps, row["worker_id"])
    return await _view(deps.db, job_id)

async def stop_job(deps: Deps, principal: Principal, job_id: str, reason: str | None) -> dict[str, Any]:
    """Owner stop; finished jobs are returned unchanged."""
    row = await _owned_job(deps.db, principal, job_id)
    await dispatch.request_stop(deps, row, reason or "user_requested")
    return await _view(deps.db, job_id)

async def job_logs(
    deps: Deps, principal: Principal, job_id: str, *, tail: int, after: int | None
) -> dict[str, Any]:
    """The last ``tail`` lines, or the lines from byte offset ``after`` when it is given."""
    row = await readable_job(deps.db, principal, job_id)
    record = await workers_service.get_worker_record(deps.db, row["worker_id"]) if row["worker_id"] else None
    if record is None or row["state"] in ("queued", "waiting_for_worker"):
        return {"lines": [], "truncated": False, "next_offset": after or 0}
    ended = row["state"] in jobs_repo.TERMINAL_STATES
    if after is None:
        page = await runner_staging.log_tail(deps, record, job_id, tail, ended=ended)
    else:
        page = await runner_staging.log_after(deps, record, job_id, after, ended=ended)
    return {"lines": page.lines, "truncated": page.truncated, "next_offset": page.next_offset}
