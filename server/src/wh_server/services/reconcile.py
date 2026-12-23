"""Reconciliation pass: runner probes, lost workers, GPU idle handoff, queue dispatch.

* Active jobs (``starting``/``running``/``stopping``) on reachable workers are
  probed by job id; only a runner ``result.json`` with ``descendants_exited``
  finishes a job (``finished``/``failed`` by exit code, ``stopped`` with a stop
  reason). Probe ``lost`` makes the job ``lost``; ``launch_failed`` fails it; an
  ``absent`` job directory of a ``starting`` job is (re)launched (the runner's
  exclusive ``launch.json`` makes that idempotent). A failed probe or a
  ``starting`` reply changes nothing: an ambiguous launch keeps its GPU claim.
* Jobs on a worker that has been offline for ``LOST_AFTER_OFFLINE_SECONDS``
  beyond the offline threshold become ``lost``; earlier they are left alone.
* GPU idle handoff (ARCHITECTURE §9), ``shared`` workers only: a running GPU
  job whose GPUs all report valid telemetry with no workload process and 0 %
  utilization is idle; idle for ``GPU_IDLE_SECONDS`` while a GPU job is queued
  on the same worker, it is stopped with reason ``gpu_idle_timeout``.
* Workers with queued or waiting jobs are dispatched (covers missed triggers).
"""

from __future__ import annotations

import asyncio
import logging

from ..database import Row
from ..deps import Deps
from ..repos import jobs as jobs_repo
from ..repos import queue as queue_repo
from ..repos import workers as workers_repo
from . import dispatch, runner_staging
from . import jobs as jobs_service
from . import workers as workers_service

log = logging.getLogger(__name__)

PASS_INTERVAL_SECONDS = 10.0
LOST_AFTER_OFFLINE_SECONDS = 600.0
GPU_IDLE_SECONDS = 600.0
GPU_IDLE_REASON = "gpu_idle_timeout"
PROBE_TIMEOUT = 30.0

def worker_lost(worker: Row, now: float, started_at: float) -> bool:
    """Offline for ``LOST_AFTER_OFFLINE_SECONDS`` after the offline threshold passed.

    Silence counts from ``started_at`` at the earliest: heartbeats could not
    arrive while the server was down.
    """
    if worker["status"] != "offline":
        return False
    last = worker["last_heartbeat"]
    since = started_at if last is None else max(last, started_at)
    return now - since >= workers_service.OFFLINE_AFTER_SECONDS + LOST_AFTER_OFFLINE_SECONDS

async def probe_job(deps: Deps, job: Row) -> None:
    worker = await workers_service.get_worker_record(deps.db, job["worker_id"])
    if worker is None or dispatch.is_launching(deps, job["id"]):
        return
    reply = await runner_staging.run_runner(
        deps, worker, ["probe", runner_staging.job_dir(worker, job["id"])], timeout=PROBE_TIMEOUT
    )
    if reply.view is None:
        log.info("probe of job %s failed: %s", job["id"], reply.error)
        return
    state = reply.view.get("state")
    if state == "running":
        await dispatch.mark_running(deps, job, reply.view.get("runtime") or {})
        if job["state"] == "stopping" and _stop_overdue(deps, job):
            await jobs_repo.update_job(deps.db, job["id"], {"stop_requested_at": deps.clock()})
            await dispatch.request_stop(deps, job, job["stop_reason"] or "user_requested")
    elif state == "finished":
        if not await dispatch.apply_result(deps, job, reply.view):
            await dispatch.mark_lost(deps, job, "result without proof that descendants exited")
    elif state == "lost":
        await dispatch.mark_lost(deps, job, "runner supervisor is gone without a result")
    elif state == "launch_failed":
        launch_error = reply.view.get("launch_error") or {}
        await dispatch.fail_launch(deps, job, str(launch_error.get("error") or "launch failed"))
    elif state == "absent":
        if job["state"] == "starting":
            await dispatch.launch(deps, worker, job)  # claimed but never launched (e.g. server restart)
        else:
            await dispatch.mark_lost(deps, job, "job directory is missing")

def _stop_overdue(deps: Deps, job: Row) -> bool:
    requested = job["stop_requested_at"]
    return requested is None or deps.clock() - requested > dispatch.STOP_TRANSPORT_TIMEOUT

def gpus_idle(worker: Row, indices: list[int]) -> bool:
    """All given GPUs report valid telemetry, no workload process and 0 % utilization."""
    by_index = {gpu.get("index"): gpu for gpu in worker["gpus"]}
    for index in indices:
        gpu = by_index.get(index)
        if (
            gpu is None
            or gpu.get("activity_valid") is not True
            or gpu.get("workload_process_count") != 0
            or gpu.get("utilization_percent") != 0
        ):
            return False
    return bool(indices)

async def idle_handoff(deps: Deps, worker: Row, active: list[Row], queued: list[Row]) -> None:
    if worker["kind"] != "shared" or worker["status"] == "offline":
        return
    now = deps.clock()
    gpu_waiting = any(job["gpu_count"] > 0 for job in queued)
    for job in active:
        if job["state"] != "running" or job["gpu_count"] == 0:
            continue
        if not gpus_idle(worker, job["gpu_indices"]):
            if job["gpu_idle_since"] is not None:
                await jobs_repo.update_job(deps.db, job["id"], {"gpu_idle_since": None})
            continue
        # Idleness is measured independently of competition (ARCHITECTURE §9 and the
        # multi-user spec it was taken from: "600 s of non-display inactivity while
        # another GPU job waits" means the job has been idle for 600 s and a GPU job
        # is waiting now). The stop happens only while GPU work waits, so a job
        # that was already idle for 600 s yields as soon as someone queues.
        if job["gpu_idle_since"] is None:
            await jobs_repo.update_job(deps.db, job["id"], {"gpu_idle_since": now})
        elif gpu_waiting and now - job["gpu_idle_since"] >= GPU_IDLE_SECONDS:
            log.info("stopping idle GPU job %s on worker %s", job["id"], worker["id"])
            await dispatch.request_stop(deps, job, GPU_IDLE_REASON)

async def reconcile_worker(deps: Deps, worker: Row) -> None:
    now = deps.clock()
    active = await jobs_repo.list_worker_jobs(deps.db, worker["id"], jobs_repo.ACTIVE_STATES)
    if worker_lost(worker, now, deps.started_at):
        for job in active:
            await dispatch.mark_lost(deps, job, "worker offline")
        return
    if worker["status"] == "offline":
        return
    for job in active:
        await probe_job(deps, job)
    active = await jobs_repo.list_worker_jobs(deps.db, worker["id"], jobs_repo.ACTIVE_STATES)
    queued = await jobs_repo.list_worker_jobs(deps.db, worker["id"], ("queued",))
    await idle_handoff(deps, worker, active, queued)
    if await jobs_repo.list_worker_jobs(deps.db, worker["id"], ("waiting_for_worker",)):
        await jobs_service.on_worker_online(deps, worker["id"])
    else:
        await dispatch.dispatch_worker(deps, worker["id"])

async def reconcile_once(deps: Deps) -> None:
    """One full pass over every worker with unfinished jobs; one worker's failure never stops the rest."""
    worker_ids = {job["worker_id"] for job in await jobs_repo.list_jobs_in_states(deps.db, jobs_repo.ACTIVE_STATES)}
    worker_ids |= set(await jobs_repo.workers_with_queued_jobs(deps.db))
    for worker_id in sorted(worker_id for worker_id in worker_ids if worker_id):
        worker = await workers_repo.get_worker(deps.db, worker_id)
        if worker is None:
            continue
        try:
            await reconcile_worker(deps, worker)
        except Exception:
            log.exception("reconciling worker %s failed", worker_id)
    await queue_repo.delete_expired_previews(deps.db, now=deps.clock())

async def loop(deps: Deps) -> None:
    while True:
        await reconcile_once(deps)
        await asyncio.sleep(PASS_INTERVAL_SECONDS)
