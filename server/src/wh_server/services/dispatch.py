"""Job execution on workers: GPU claims, launches, runner results, stops, events.

Every state change goes through a guarded ``repos.jobs.transition`` in one
transaction with its event, so a lost race (a concurrent stop, a reconcile
pass) never double-applies. GPU claims are serialized per worker by an
in-process lock; the FIFO head blocks every later queued job until enough of
the worker's GPUs are usable (``gpu_eligibility``: known idle, not claimed by a
``starting``/``running``/``stopping`` job). Jobs see their GPUs by device UUID.

A launch whose outcome is unknown (transport error, no runner reply) keeps
the job ``starting`` with its GPU claim; the reconciler probes the job
directory by job id and only positive evidence (``launch_failed``, a lost
supervisor, or a launch that was never sent) fails it.
"""

from __future__ import annotations

import asyncio
import json
import shlex
import signal as signal_module
import weakref
from dataclasses import dataclass, field
from typing import Any

from ..database import Conn, Database, Row, Transaction
from ..deps import Deps
from ..ports import WorkerRecord
from ..repos import events as events_repo
from ..repos import jobs as jobs_repo
from ..repos import queue as queue_repo
from . import gpu_eligibility, runner_staging
from . import workers as workers_service

STOP_GRACE_SECONDS = 30
STOP_TRANSPORT_TIMEOUT = STOP_GRACE_SECONDS + 30
LAUNCH_TRANSPORT_TIMEOUT = 60

@dataclass
class _State:
    locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    launching: set[str] = field(default_factory=set)

_states: weakref.WeakKeyDictionary[Database, _State] = weakref.WeakKeyDictionary()

def _state(deps: Deps) -> _State:
    return _states.setdefault(deps.db, _State())

def worker_lock(deps: Deps, worker_id: str) -> asyncio.Lock:
    return _state(deps).locks.setdefault(worker_id, asyncio.Lock())

def is_launching(deps: Deps, job_id: str) -> bool:
    return job_id in _state(deps).launching

# ── Events ────────────────────────────────────────────────────────────

EVENT_FOR_STATE = {
    "running": "job_started",
    "finished": "job_finished",
    "failed": "job_failed",
    "stopped": "job_stopped",
    "lost": "job_lost",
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
        details={"name": job["name"], "state": state, **details},
    )

async def move(
    deps: Deps, job: Row, *, from_states: tuple[str, ...], state: str, fields: dict[str, Any] | None = None,
    details: dict[str, Any] | None = None,
) -> bool:
    """Guarded transition to ``state`` plus its event (if any); False when the job moved on already."""
    now = deps.clock()
    async with deps.db.transaction() as tx:
        changed = await jobs_repo.transition(
            tx, job["id"], from_states=from_states, fields={"state": state, **(fields or {})}
        )
        if changed and state in EVENT_FOR_STATE:
            await _emit(tx, job, state, now=now, details=details or {})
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
    fields: dict[str, Any] = {
        "exit_code": result.get("exit_code"),
        "exit_signal": _signal_number(result.get("signal")),
        "descendants_exited": 1,
        "finished_at": result.get("finished_at") or now,
        "started_at": job["started_at"] or runtime.get("started_at") or now,
        "stop_reason": job["stop_reason"] or result.get("stop_reason"),
        "last_probe_at": now,
        "gpu_idle_since": None,
        **{key: value for key, value in runtime_fields(runtime).items() if value is not None},
    }
    return await move(
        deps, job, from_states=jobs_repo.ACTIVE_STATES, state=state, fields=fields,
        details={"exit_code": fields["exit_code"], "stop_reason": fields["stop_reason"]},
    )

async def mark_running(deps: Deps, job: Row, runtime: dict[str, Any]) -> None:
    """Record the runtime proof; ``starting`` becomes ``running`` (a ``stopping`` job stays)."""
    now = deps.clock()
    fields = {**runtime_fields(runtime), "started_at": job["started_at"] or runtime.get("started_at") or now,
              "last_probe_at": now}
    if not await move(deps, job, from_states=("starting",), state="running", fields=fields):
        await jobs_repo.update_job(deps.db, job["id"], fields)

async def fail_launch(deps: Deps, job: Row, error: str) -> None:
    now = deps.clock()
    await move(
        deps, job, from_states=("starting", "stopping"), state="failed",
        fields={"launch_error": error, "finished_at": now}, details={"error": error},
    )

async def mark_lost(deps: Deps, job: Row, reason: str) -> None:
    await move(
        deps, job, from_states=jobs_repo.ACTIVE_STATES, state="lost",
        fields={"finished_at": deps.clock(), "gpu_idle_since": None}, details={"reason": reason},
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
    return {
        "CUDA_VISIBLE_DEVICES": ",".join(gpu_uuids),
        "WH_JOB_ID": job["id"],
        "WH_JOB_NAME": job["name"],
        "WH_WORKER_ID": job["worker_id"],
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

async def launch(deps: Deps, worker: WorkerRecord, job: Row) -> None:
    """Write the job directory and ``launch`` it; the job is in ``starting`` (claimed) already."""
    state = _state(deps)
    if job["id"] in state.launching:
        return
    state.launching.add(job["id"])
    try:
        gpu_uuids = await _claimed_gpu_uuids(deps, job)
        if isinstance(gpu_uuids, str):
            await fail_launch(deps, job, gpu_uuids)
            return
        error = await runner_staging.write_job_dir(deps, worker, job["id"], {
            "script.sh": (job_script(job["cwd"], job["command"]), 0o700),
            "env.json": (json.dumps(job_env(job, gpu_uuids)), 0o600),
        })
        if error is not None:
            await fail_launch(deps, job, error)  # nothing was launched
            return
        reply = await runner_staging.run_runner(
            deps, worker, ["launch", runner_staging.job_dir(worker, job["id"])],
            timeout=LAUNCH_TRANSPORT_TIMEOUT,
        )
        await apply_launch_reply(deps, job, reply)
    finally:
        state.launching.discard(job["id"])

async def apply_launch_reply(deps: Deps, job: Row, reply: runner_staging.RunnerReply) -> None:
    """Apply a ``launch`` reply; anything short of positive evidence leaves the job ``starting``."""
    if not reply.sent:
        await fail_launch(deps, job, reply.error or "the runner could not be staged")
        return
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
        await fail_launch(deps, job, str(launch_error.get("error") or "launch failed"))
    elif probe_state == "lost":
        await mark_lost(deps, job, "runner supervisor is gone without a result")
    # Otherwise (``starting``, a runner error, a dropped connection, no reply) the
    # job may be running: keep the claim; the reconciler probes it by job id.

# ── Dispatch ──────────────────────────────────────────────────────────

async def usable_gpu_indices(conn: Conn, worker_row: Row) -> list[int]:
    allocated = await jobs_repo.allocated_gpus(conn, worker_row["id"])
    return gpu_eligibility.usable_indices(worker_row, allocated)

async def _claim_heads(deps: Deps, worker_id: str) -> list[Row]:
    """Move FIFO heads that fit into ``starting`` with their GPU indices, in one transaction."""
    claimed: list[Row] = []
    async with deps.db.transaction() as tx:
        worker_row = await queue_repo.get_worker_row(tx, worker_id)
        if worker_row is None or worker_row["status"] == "offline":
            return []
        free = await usable_gpu_indices(tx, worker_row)
        queued = await jobs_repo.list_worker_jobs(tx, worker_id, ("queued",))
        for job in queued:
            if job["gpu_count"] > len(free):
                break
            indices, free = free[: job["gpu_count"]], free[job["gpu_count"]:]
            await jobs_repo.transition(tx, job["id"], from_states=("queued",), fields={
                "state": "starting", "gpu_indices": indices, "queue_position": None, "gpu_idle_since": None,
            })
            claimed.append({**job, "state": "starting", "gpu_indices": indices, "queue_position": None})
        if claimed:
            remaining = [job["id"] for job in queued[len(claimed):]]
            await jobs_repo.set_queue_positions(tx, worker_id, remaining)
            await queue_repo.bump_revision(tx, worker_id)
    return claimed

async def dispatch_worker(deps: Deps, worker_id: str) -> list[str]:
    """Start every FIFO head that fits now; returns the ids of the jobs launched."""
    async with worker_lock(deps, worker_id):
        claimed = await _claim_heads(deps, worker_id)
    if not claimed:
        return []
    worker = await workers_service.get_worker_record(deps.db, worker_id)
    for job in claimed:
        if worker is None:
            await fail_launch(deps, job, "worker has no transport address")
        else:
            await launch(deps, worker, job)
    return [job["id"] for job in claimed]

# ── Stop ──────────────────────────────────────────────────────────────

async def request_stop(deps: Deps, job: Row, reason: str) -> None:
    """Stop one job: queued/waiting ones end at once; active ones get a sticky runner stop."""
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
                await request_stop(deps, fresh, reason)
        return
    if job["state"] not in jobs_repo.ACTIVE_STATES:
        return
    await jobs_repo.transition(
        deps.db, job["id"], from_states=("starting", "running"),
        fields={"state": "stopping", "stop_reason": reason, "stop_requested_at": now},
    )
    worker = await workers_service.get_worker_record(deps.db, job["worker_id"]) if job["worker_id"] else None
    if worker is None:
        return
    reply = await runner_staging.run_runner(
        deps, worker,
        ["stop", runner_staging.job_dir(worker, job["id"]), "--reason", reason, "--grace", str(STOP_GRACE_SECONDS)],
        timeout=STOP_TRANSPORT_TIMEOUT,
    )
    view = reply.view or {}
    if view.get("state") == "finished":
        fresh = await jobs_repo.get_job(deps.db, job["id"])
        if fresh is not None:
            await apply_result(deps, fresh, view)
    if job["worker_id"]:
        await dispatch_worker(deps, job["worker_id"])
