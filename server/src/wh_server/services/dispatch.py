"""Job execution on workers: GPU claims, launches, runner results, stops, events.

Every state change goes through a guarded ``repos.jobs.transition`` in one
transaction with its event, so a lost race (a concurrent stop, a reconcile
pass) never double-applies. GPU claims are serialized per worker by an
in-process lock and follow the queue rule (``board_projection.claims``) on the
worker's usable GPUs (``gpu_eligibility``: known idle, not claimed by a
``starting``/``running``/``stopping`` job). Jobs see their GPUs by device UUID.
While an image update of the worker is pending, no job is claimed.

A launch whose outcome is unknown (transport error, no runner reply) keeps
the job ``starting`` with its GPU claim; the reconciler probes the job
directory by job id and only positive evidence (``launch_failed`` or a lost
supervisor) fails it.

``launch_error`` of a ``starting`` or ``stopping`` job is set exactly while the
job is provably not launched. Every claim sets it, and it is cleared before the
launch command is sent. The reconciler launches such a job again. It fails when
the worker reports the error itself, or when all attempts failed for
``LAUNCH_RETRY_SECONDS`` while the worker was online.

Launches run in background tasks (``start_launches``), because a worker whose
SSH hangs would otherwise hold up whoever started them.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shlex
import signal as signal_module
import weakref
from dataclasses import dataclass, field
from itertools import takewhile
from typing import Any

from ..database import Conn, Database, Row, Transaction
from ..deps import Deps
from ..repos import events as events_repo
from ..repos import jobs as jobs_repo
from ..repos import queue as queue_repo
from ..repos import worker_updates as updates_repo
from ..repos import workers as workers_repo
from . import board_projection as projection
from . import gpu_eligibility, runner_staging
from . import workers as workers_service

STOP_GRACE_SECONDS = 30
STOP_TRANSPORT_TIMEOUT = STOP_GRACE_SECONDS + 30
PREEMPT_GRACE_SECONDS = 60
PREEMPT_TRANSPORT_TIMEOUT = PREEMPT_GRACE_SECONDS + 30
LAUNCH_TRANSPORT_TIMEOUT = 60
# Claimed jobs of one worker that are launched at the same time (each needs a few SSH calls).
LAUNCH_CONCURRENCY = 5
LAUNCH_RETRY_SECONDS = 10 * 60
# How long a submission waits for the launch of its job. Clients give up after 60 s.
LAUNCH_WAIT_SECONDS = 20
NOT_LAUNCHED = "not launched yet"
STOPPED_UNLAUNCHED = "stopped before it was launched"
GPU_TAKEN = "the paired worker took a GPU of the job"
GPUS_RENUMBERED = "the worker numbers its GPUs differently since the job got them"

log = logging.getLogger(__name__)

@dataclass
class _State:
    locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    # Job id → its launch, which waits for a slot of the worker or runs. A job never has two.
    launches: dict[str, asyncio.Task[None]] = field(default_factory=dict)
    launch_slots: dict[str, asyncio.Semaphore] = field(default_factory=dict)
    # Job id → start of its first and of its latest launch attempt. In memory, so the time while the
    # server is down does not count.
    launch_attempts: dict[str, tuple[float, float]] = field(default_factory=dict)

_states: weakref.WeakKeyDictionary[Database, _State] = weakref.WeakKeyDictionary()

def _state(deps: Deps) -> _State:
    return _states.setdefault(deps.db, _State())

def worker_lock(deps: Deps, worker_id: str) -> asyncio.Lock:
    return _state(deps).locks.setdefault(worker_id, asyncio.Lock())

def is_launching(deps: Deps, job_id: str) -> bool:
    return job_id in _state(deps).launches

# ── Events ────────────────────────────────────────────────────────────

EVENT_FOR_STATE = {
    "running": "job_started",
    "finished": "job_finished",
    "failed": "job_failed",
    "stopped": "job_stopped",
}

async def _emit(tx: Transaction, job: Row, state: str, *, now: float, details: dict[str, Any]) -> None:
    await events_repo.append_event(
        tx,
        user_id=job["owner_user_id"],
        type=EVENT_FOR_STATE[state],
        now=now,
        worker_id=job["worker_id"],
        job_id=job["id"],
        lease_id=job["lease_id"],
        recipient=job["recipient"],
        details={"name": job["name"], "job_name": job["name"], "state": state, **details},
    )


async def emit_preempting(
    tx: Transaction, job: Row, *, now: float, reason: str, grace: int = PREEMPT_GRACE_SECONDS
) -> None:
    await events_repo.append_event(
        tx,
        user_id=job["owner_user_id"],
        type="job_preempting",
        now=now,
        worker_id=job["worker_id"],
        job_id=job["id"],
        lease_id=job["lease_id"],
        recipient=job["recipient"],
        details={
            "name": job["name"],
            "job_name": job["name"],
            "state": "stopping",
            "reason": reason,
            "grace_seconds": grace,
        },
    )

async def move(
    deps: Deps, job: Row, *, from_states: tuple[str, ...], state: str, fields: dict[str, Any] | None = None,
    details: dict[str, Any] | None = None,
) -> bool:
    """``_move`` in its own transaction."""
    async with deps.db.transaction() as tx:
        return await _move(
            tx, job, from_states=from_states, state=state, fields=fields or {}, details=details or {},
            now=deps.clock(),
        )


async def _move(
    tx: Transaction, job: Row, *, from_states: tuple[str, ...], state: str, fields: dict[str, Any],
    details: dict[str, Any], now: float,
) -> bool:
    """Guarded transition to ``state`` plus its event (if any); False when the job moved on already."""
    changed = await jobs_repo.transition(tx, job["id"], from_states=from_states, fields={"state": state, **fields})
    if changed and state in EVENT_FOR_STATE:
        await _emit(tx, job, state, now=now, details=details)
    return changed

# ── Runner results ────────────────────────────────────────────────────

def _signal_number(name: object) -> int | None:
    if not isinstance(name, str):
        return None
    try:
        return int(signal_module.Signals[name])
    except KeyError:
        return None

def runtime_fields(runtime: dict[str, Any]) -> dict[str, Any]:
    return {
        "runner_pid": runtime.get("pid"),
        "runner_pgid": runtime.get("pgid"),
        "runner_boot_id": runtime.get("boot_id"),
        "runner_version": runtime.get("runner_version"),
    }

def terminal_state(job: Row, result: dict[str, Any]) -> str:
    if job["stop_reason"] or result.get("stop_reason"):
        return "stopped"
    return "finished" if result.get("exit_code") == 0 else "failed"

async def apply_result(deps: Deps, job: Row, view: dict[str, Any]) -> bool:
    """Record a proven completion (``result.json`` with ``descendants_exited``)."""
    result = view.get("result") or {}
    if result.get("descendants_exited") is not True:
        return False
    runtime = view.get("runtime") or {}
    state = terminal_state(job, result)
    now = deps.clock()
    stop_reason = job["stop_reason"] or result.get("stop_reason")
    failure_reason: str | None = None
    if result.get("oom") is True and not stop_reason:
        limit_mb: int | None = None
        if job["worker_id"]:
            worker_row = await workers_repo.get_worker(deps.db, job["worker_id"])
            if worker_row is not None:
                pool_host = worker_row["environment"].get("pool_host")
                if isinstance(pool_host, dict):
                    limit_mb = pool_host.get("memory_limit_mb")
        if limit_mb:
            failure_reason = f"oom: guest memory limit {limit_mb} MiB exceeded"
        else:
            failure_reason = "oom: guest memory limit exceeded"
        state = "failed"
    fields: dict[str, Any] = {
        "exit_code": result.get("exit_code"),
        "exit_signal": _signal_number(result.get("signal")),
        "descendants_exited": 1,
        "finished_at": result.get("finished_at") or now,
        "started_at": job["started_at"] or runtime.get("started_at") or now,
        "stop_reason": stop_reason,
        "failure_reason": failure_reason,
        "last_probe_at": now,
        "gpu_idle_since": None,
        **{key: value for key, value in runtime_fields(runtime).items() if value is not None},
    }
    details: dict[str, Any] = {"exit_code": fields["exit_code"], "stop_reason": fields["stop_reason"]}
    if failure_reason:
        details["error"] = failure_reason
        details["failure_reason"] = failure_reason
    return await move(
        deps, job, from_states=jobs_repo.ACTIVE_STATES, state=state, fields=fields,
        details=details,
    )

async def mark_running(deps: Deps, job: Row, runtime: dict[str, Any]) -> None:
    """Record the runtime proof; ``starting`` becomes ``running`` (a ``stopping`` job stays)."""
    now = deps.clock()
    fields = {**runtime_fields(runtime), "started_at": job["started_at"] or runtime.get("started_at") or now,
              "last_probe_at": now}
    if not await move(deps, job, from_states=("starting",), state="running", fields=fields):
        await jobs_repo.update_job(deps.db, job["id"], fields)

async def fail_job(deps: Deps, job: Row, reason: str) -> None:
    """``fail_job_in`` in its own transaction."""
    async with deps.db.transaction() as tx:
        await fail_job_in(tx, job, reason, now=deps.clock())


async def fail_job_in(tx: Transaction, job: Row, reason: str, *, now: float) -> None:
    """End an active job without a result: ``failed``, or ``stopped`` when a stop was requested
    (also one after ``job`` was loaded)."""
    current = await jobs_repo.get_job(tx, job["id"])
    if current is None:
        return
    await _move(
        tx, current, from_states=jobs_repo.ACTIVE_STATES,
        state="stopped" if current["state"] == "stopping" else "failed",
        fields={"finished_at": now, "gpu_idle_since": None, "failure_reason": reason},
        details={"error": reason, "failure_reason": reason, "stop_reason": current["stop_reason"]}, now=now,
    )

# ── Launch ────────────────────────────────────────────────────────────

def job_script(cwd: str | None, command: str) -> str:
    if cwd is None or cwd in ("", "~"):
        change = 'cd "$HOME"'
    elif cwd.startswith("~/"):
        change = f'cd "$HOME"/{shlex.quote(cwd[2:])}'
    else:
        change = f"cd {shlex.quote(cwd)}"
    return f"#!/bin/bash\n{change} || exit 97\n{command}\n"

def job_env(job: Row, gpu_uuids: list[str]) -> dict[str, str]:
    """``CUDA_VISIBLE_DEVICES`` lists the claimed GPUs' UUIDs (never ordinals: inside a
    constrained allocation an ordinal does not name the same device as the reported index)."""
    env = {
        "CUDA_VISIBLE_DEVICES": ",".join(gpu_uuids),
        "WH_JOB_ID": job["id"],
        "WH_JOB_NAME": job["name"],
        "WH_WORKER_ID": job["worker_id"],
    }
    if job.get("preemptible"):
        env["WH_PREEMPTIBLE"] = "1"
        env["WH_PREEMPT_GRACE"] = str(PREEMPT_GRACE_SECONDS)
    return env


def sandbox_spec(job: Row, worker_storages: list[Row]) -> dict[str, Any]:
    """Build ``sandbox.json`` for a pool job; binds only the job's declared storages."""
    by_name = {s["name"]: s["path"] for s in worker_storages}
    paths = [by_name[name] for name in (job.get("storages") or []) if name in by_name]
    return {
        "network": False,
        "storages": paths,
        "oom_score_adj": 1000,
        "pool_host_file": "/var/lib/wh/pool-host.json",
    }

async def _claimed_gpu_uuids(deps: Deps, job: Row) -> list[str] | str:
    """Device UUIDs of the job's claimed GPUs, or an error when one is no longer reported."""
    if not job["gpu_indices"]:
        return []
    worker_row = await queue_repo.get_worker_row(deps.db, job["worker_id"])
    uuids = gpu_eligibility.uuid_by_index(worker_row) if worker_row is not None else {}
    missing = [index for index in job["gpu_indices"] if index not in uuids]
    if missing:
        return f"claimed GPUs {missing} are no longer reported with a device UUID"
    return [uuids[index] for index in job["gpu_indices"]]

async def end_unlaunched(deps: Deps, job: Row) -> None:
    """End a job that is provably not launched if it was stopped: there is no process to wait for."""
    async with deps.db.transaction() as tx:
        current = await jobs_repo.get_job(tx, job["id"])
        if current is not None and current["state"] == "stopping":
            await fail_job_in(tx, current, STOPPED_UNLAUNCHED, now=deps.clock())

def _launch_never_sent(job: Row) -> bool:
    """No launch command was ever sent for the job. The reconciler probes a job only after one was
    sent, and records in ``last_probe_at`` that it found nothing."""
    return job["launch_error"] is not None and job["last_probe_at"] is None

async def launch_attempt_failed(deps: Deps, job: Row, error: str) -> None:
    """The latest attempt did not launch the job, and that was no error on the worker. The job keeps
    its claim for the next attempt, unless its attempts failed for ``LAUNCH_RETRY_SECONDS``.

    The time ends with the latest attempt, not now: when the connection returns after a long
    outage, the job gets another attempt first.
    """
    if not await jobs_repo.transition(
        deps.db, job["id"], from_states=("starting",), fields={"launch_error": error}
    ):
        await end_unlaunched(deps, job)
        return
    first, latest = _state(deps).launch_attempts.get(job["id"], (0.0, 0.0))
    if latest - first >= LAUNCH_RETRY_SECONDS:
        minutes = LAUNCH_RETRY_SECONDS // 60
        await fail_job(deps, job, f"the job could not be launched for {minutes} minutes: {error}")
    elif latest == first:
        log.warning("job %s is not launched yet, the reconciler tries again: %s", job["id"], error)

def keep_launch_attempts(deps: Deps, job_ids: set[str]) -> None:
    """Forget the launch attempts of all jobs except ``job_ids``."""
    attempts = _state(deps).launch_attempts
    for job_id in attempts.keys() - job_ids:
        del attempts[job_id]

async def _requeue(tx: Transaction, job: Row, reason: str) -> None:
    """Give up the claim of a job that is provably not launched. It returns to the front of the
    queue, behind older jobs that returned before (queued jobs have a ``launch_error`` only then)."""
    queued = await jobs_repo.list_worker_jobs(tx, job["worker_id"], ("queued",))
    if not await jobs_repo.transition(tx, job["id"], from_states=("starting",), fields={
        "state": "queued", "gpu_indices": [], "launch_error": reason,
    }):
        return
    returned = takewhile(
        lambda row: row["launch_error"] is not None and row["created_at"] <= job["created_at"], queued
    )
    order = [row["id"] for row in queued]
    order.insert(len(list(returned)), job["id"])
    await jobs_repo.set_queue_positions(tx, job["worker_id"], order)
    await queue_repo.bump_revision(tx, job["worker_id"])
    log.info("job %s is queued again: %s", job["id"], reason)

async def _launch(deps: Deps, job_id: str) -> None:
    """Write the job directory and ``launch`` it, if the job is still claimed and not launched.

    A stop may come at any time after the claim. It first changes the state and then calls the
    runner, which can record the stop only in an existing job directory. The state is therefore
    checked again once the directory exists: an earlier stop is visible there, and a later one is
    recorded in the directory, where the runner finds it.

    Nothing is launched once an update was sent to the worker, because its restart would end the
    job. The reconciler launches the job after the update.

    Claims of an offline worker do not count for the paired worker (personal <-> pool), so that one
    may have claimed the job's GPUs meanwhile. The job then waits for them in the queue again. So
    does a job for exact GPUs when its claimed indices no longer name these GPUs.
    """
    job = await jobs_repo.get_job(deps.db, job_id)
    if job is None or job["launch_error"] is None:
        return
    if job["state"] != "starting":
        await end_unlaunched(deps, job)
        return
    if job["worker_update"] == "installing":
        return
    now = deps.clock()
    attempts = _state(deps).launch_attempts
    attempts[job_id] = (attempts.get(job_id, (now, now))[0], now)
    worker = await workers_service.get_worker_record(deps.db, job["worker_id"])
    if worker is None:
        await fail_job(deps, job, "worker has no transport address")
        return
    gpu_uuids = await _claimed_gpu_uuids(deps, job)
    if job["target_gpu_uuids"] is not None and gpu_uuids != job["target_gpu_uuids"]:
        async with deps.db.transaction() as tx:
            await _requeue(tx, job, GPUS_RENUMBERED)
        await end_unlaunched(deps, job)
        return
    if isinstance(gpu_uuids, str):
        await fail_job(deps, job, gpu_uuids)
        return
    files: dict[str, tuple[str, int]] = {
        "script.sh": (job_script(job["cwd"], job["command"]), 0o700),
        "env.json": (json.dumps(job_env(job, gpu_uuids)), 0o600),
    }
    if job.get("preemptible"):
        worker_storages = await workers_repo.list_worker_storages(deps.db, worker.id)
        files["sandbox.json"] = (json.dumps(sandbox_spec(job, worker_storages)), 0o600)
    # Staged first, so that nothing slow comes between the checks below and the launch.
    runner = await runner_staging.ensure_runner(deps, worker)
    if isinstance(runner, runner_staging.WriteError):
        error = runner
    else:
        error = await runner_staging.write_job_dir(deps, worker, job_id, files)
    if error is None:
        async with deps.db.transaction() as tx:
            if await updates_repo.hold_state(tx, worker.id) == "installing":
                return
            worker_row = await queue_repo.get_worker_row(tx, worker.id)
            if worker_row is not None and not await paired_claimed_gpu_uuids(tx, worker_row) & set(gpu_uuids):
                # Cleared before the launch command is sent: from then on the job may be running.
                claimed = await jobs_repo.transition(
                    tx, job_id, from_states=("starting",), fields={"launch_error": None}
                )
            else:
                claimed = False
                await _requeue(tx, job, GPU_TAKEN)
        if not claimed:  # queued again or stopped meanwhile
            await end_unlaunched(deps, job)
            return
        reply = await runner_staging.run_runner(
            deps, worker, ["launch", runner_staging.job_dir(worker, job_id)],
            timeout=LAUNCH_TRANSPORT_TIMEOUT,
        )
        error = reply.staging_error
        if error is None:
            await apply_launch_reply(deps, job, reply)
            return
    if error.on_worker:
        await fail_job(deps, job, error.message)
    else:
        await launch_attempt_failed(deps, job, error.message)

async def apply_launch_reply(deps: Deps, job: Row, reply: runner_staging.RunnerReply) -> None:
    """Apply a ``launch`` reply; anything short of positive evidence leaves the job ``starting``."""
    view = reply.view or {}
    probe_state = view.get("state")
    if probe_state == "running":
        await mark_running(deps, job, view.get("runtime") or {})
    elif probe_state == "finished":
        await mark_running(deps, job, view.get("runtime") or {})
        fresh = await jobs_repo.get_job(deps.db, job["id"])
        if fresh is not None:
            await apply_result(deps, fresh, view)
    elif probe_state == "launch_failed":
        launch_error = view.get("launch_error") or {}
        await fail_job(deps, job, str(launch_error.get("error") or "launch failed"))
    elif probe_state == "lost":
        await fail_job(deps, job, "runner supervisor is gone without a result")
    # Otherwise (``starting``, a runner error, a dropped connection, no reply) the
    # job may be running: keep the claim; the reconciler probes it by job id.

# ── Dispatch ──────────────────────────────────────────────────────────

async def paired_claimed_gpu_uuids(conn: Conn, worker_row: Row) -> set[str]:
    """Device UUIDs held by active jobs on any paired worker (personal <-> pool) sharing the host."""
    owner_id = worker_row.get("owner_user_id")
    machine_hash = worker_row.get("machine_id_hash")
    if not owner_id or not machine_hash:
        return set()
    if worker_row["kind"] == "personal":
        paired = await workers_repo.find_paired_pool_workers(conn, owner_id, machine_hash)
    elif worker_row["kind"] == "pool":
        paired = await workers_repo.find_paired_personal_workers(conn, owner_id, machine_hash)
    else:
        return set()
    claimed: set[str] = set()
    for sibling in paired:
        uuids_by_idx = gpu_eligibility.uuid_by_index(sibling)
        allocated = await jobs_repo.allocated_gpus(conn, sibling["id"])
        for idx in allocated:
            if idx in uuids_by_idx:
                claimed.add(uuids_by_idx[idx])
    return claimed


async def usable_gpu_indices(conn: Conn, worker_row: Row) -> list[int]:
    allocated = await jobs_repo.allocated_gpus(conn, worker_row["id"])
    paired_uuids = await paired_claimed_gpu_uuids(conn, worker_row)
    return sorted({
        gpu["index"]
        for gpu in worker_row["gpus"]
        if gpu_eligibility.gpu_usable(gpu, allocated, preemptible_uuids=paired_uuids)
    })

async def _paired_personal_has_queued_gpu_job(conn: Conn, pool_worker: Row) -> bool:
    """True if any paired personal worker on the same host has a queued GPU job waiting."""
    owner_id = pool_worker.get("owner_user_id")
    machine_hash = pool_worker.get("machine_id_hash")
    if not owner_id or not machine_hash:
        return False
    paired = await workers_repo.find_paired_personal_workers(conn, owner_id, machine_hash)
    for personal in paired:
        if await updates_repo.hold_state(conn, personal["id"]):
            continue  # its jobs cannot start now
        queued = await jobs_repo.list_worker_jobs(conn, personal["id"], ("queued",))
        if any(job["gpu_count"] > 0 for job in queued):
            return True
    return False


async def _claim_heads(deps: Deps, worker_id: str) -> list[str]:
    """Move the queued jobs that the queue rule starts now into ``starting`` with their GPU indices,
    in one transaction.

    CPU jobs are queued only by an update or a paused pool worker.
    """
    async with deps.db.transaction() as tx:
        worker_row = await queue_repo.get_worker_row(tx, worker_id)
        if worker_row is None or worker_row["status"] == "offline":
            return []
        if await updates_repo.hold_state(tx, worker_id):
            return []
        if worker_row["kind"] == "pool":
            if not worker_row.get("pool_enabled", True):
                return []
            pool_host = worker_row["environment"].get("pool_host")
            if isinstance(pool_host, dict) and pool_host.get("owner_active"):
                return []
            if await _paired_personal_has_queued_gpu_job(tx, worker_row):
                return []
        queued = await jobs_repo.list_worker_jobs(tx, worker_id, ("queued",))
        claims = projection.claims(
            await usable_gpu_indices(tx, worker_row), projection.pending_requests(queued)
        )
        for job_id, indices in claims.items():
            await jobs_repo.transition(tx, job_id, from_states=("queued",), fields={
                "state": "starting", "gpu_indices": indices, "queue_position": None, "gpu_idle_since": None,
                "launch_error": NOT_LAUNCHED,
            })
        if claims:
            remaining = [job["id"] for job in queued if job["id"] not in claims]
            await jobs_repo.set_queue_positions(tx, worker_id, remaining)
            await queue_repo.bump_revision(tx, worker_id)
    return list(claims)

async def _launch_in_slot(deps: Deps, worker_id: str, job_id: str) -> None:
    slots = _state(deps).launch_slots.setdefault(worker_id, asyncio.Semaphore(LAUNCH_CONCURRENCY))
    async with slots:
        try:
            await _launch(deps, job_id)
        except Exception as error:
            log.exception("launching job %s on worker %s failed", job_id, worker_id)
            job = await jobs_repo.get_job(deps.db, job_id)
            # Without ``launch_error`` the command may have been sent, and only a probe can tell.
            if job is not None and job["launch_error"] is not None:
                await launch_attempt_failed(deps, job, f"{type(error).__name__}: {error}")

def start_launches(deps: Deps, worker_id: str, job_ids: list[str]) -> None:
    """Launch jobs that are ``starting`` already in the background: at most ``LAUNCH_CONCURRENCY``
    at a time on one worker, in this order and independently of each other. A job that is being
    launched already is left alone."""
    launches = _state(deps).launches
    for job_id in job_ids:
        if job_id not in launches:
            launches[job_id] = asyncio.create_task(_launch_in_slot(deps, worker_id, job_id))
            launches[job_id].add_done_callback(lambda _, job_id=job_id: launches.pop(job_id))

async def wait_for_launch(deps: Deps, job_id: str) -> None:
    """Wait up to ``LAUNCH_WAIT_SECONDS`` for the launch of a job. The launch goes on when the time
    is over or the caller is cancelled."""
    launch = _state(deps).launches.get(job_id)
    if launch is not None:
        await asyncio.wait({launch}, timeout=LAUNCH_WAIT_SECONDS)

async def dispatch_worker(deps: Deps, worker_id: str) -> None:
    """Claim every job that can start now, in queue order, and start their launches."""
    async with worker_lock(deps, worker_id):
        claimed = await _claim_heads(deps, worker_id)
    start_launches(deps, worker_id, claimed)

# ── Stop ──────────────────────────────────────────────────────────────

async def mark_stopping(
    deps: Deps, job: Row, reason: str, *, grace: int = STOP_GRACE_SECONDS, preempt_reason: str | None = None
) -> bool:
    """Phase 1 of stopping: mark queued jobs stopped immediately or transition active jobs to
    ``stopping`` and emit ``job_preempting``. Returns True when a runner stop call is needed.

    A job on an offline worker ends at once if no launch command was ever sent for it."""
    now = deps.clock()
    if job["state"] in ("queued", "waiting_for_worker"):
        async with deps.db.transaction() as tx:
            changed = await jobs_repo.transition(
                tx, job["id"], from_states=("queued", "waiting_for_worker"),
                fields={"state": "stopped", "stop_reason": reason, "stop_requested_at": now,
                        "finished_at": now, "queue_position": None},
            )
            if changed:
                await _emit(tx, job, "stopped", now=now, details={"stop_reason": reason})
                if job["state"] == "queued" and job["worker_id"]:
                    remaining = await jobs_repo.list_worker_jobs(tx, job["worker_id"], ("queued",))
                    await jobs_repo.set_queue_positions(tx, job["worker_id"], [r["id"] for r in remaining])
                    await queue_repo.bump_revision(tx, job["worker_id"])
        if not changed:
            fresh = await jobs_repo.get_job(deps.db, job["id"])
            if fresh is not None and fresh["state"] in jobs_repo.ACTIVE_STATES:
                return await mark_stopping(deps, fresh, reason, grace=grace, preempt_reason=preempt_reason)
        return False
    if job["state"] not in jobs_repo.ACTIVE_STATES:
        return False
    async with deps.db.transaction() as tx:
        changed = await jobs_repo.transition(
            tx, job["id"], from_states=("starting", "running"),
            fields={"state": "stopping", "stop_reason": reason, "stop_requested_at": now},
        )
        current = await jobs_repo.get_job(tx, job["id"])
        if (
            current is not None and current["state"] == "stopping"
            and current["worker_status"] == "offline" and _launch_never_sent(current)
        ):
            await fail_job_in(tx, current, STOPPED_UNLAUNCHED, now=now)
            return False
        if changed and reason == "preempted":
            await emit_preempting(tx, job, now=now, reason=preempt_reason or reason, grace=grace)
    return True


async def execute_runner_stop(
    deps: Deps, job: Row, reason: str, *, grace: int = STOP_GRACE_SECONDS
) -> None:
    """Phase 2 of stopping: send the runner ``stop`` command and apply any finished result."""
    worker = await workers_service.get_worker_record(deps.db, job["worker_id"]) if job["worker_id"] else None
    if worker is None:
        return
    reply = await runner_staging.run_runner(
        deps, worker,
        ["stop", runner_staging.job_dir(worker, job["id"]), "--reason", reason, "--grace", str(grace)],
        timeout=grace + 30,
    )
    view = reply.view or {}
    if view.get("state") == "finished":
        fresh = await jobs_repo.get_job(deps.db, job["id"])
        if fresh is not None:
            await apply_result(deps, fresh, view)
    if job["worker_id"]:
        if reason == "preempted":
            pool_row = await workers_repo.get_worker(deps.db, job["worker_id"])
            if pool_row is not None and pool_row["kind"] == "pool":
                owner_id = pool_row.get("owner_user_id")
                machine_hash = pool_row.get("machine_id_hash")
                if owner_id and machine_hash:
                    paired = await workers_repo.find_paired_personal_workers(deps.db, owner_id, machine_hash)
                    for personal in paired:
                        await dispatch_worker(deps, personal["id"])
        await dispatch_worker(deps, job["worker_id"])



async def request_stop(
    deps: Deps, job: Row, reason: str, *, grace: int = STOP_GRACE_SECONDS, preempt_reason: str | None = None
) -> None:
    """Stop one job: queued/waiting ones end at once; active ones get a sticky runner stop."""
    if await mark_stopping(deps, job, reason, grace=grace, preempt_reason=preempt_reason):
        await execute_runner_stop(deps, job, reason, grace=grace)


