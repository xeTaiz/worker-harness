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
from . import dispatch, gpu_eligibility, runner_staging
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
            reason = job["stop_reason"] or "user_requested"
            grace = (
                dispatch.PREEMPT_GRACE_SECONDS
                if reason == "preempted"
                else dispatch.STOP_GRACE_SECONDS
            )
            await dispatch.request_stop(deps, job, reason, grace=grace)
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
    timeout = (
        dispatch.PREEMPT_TRANSPORT_TIMEOUT
        if job["stop_reason"] == "preempted"
        else dispatch.STOP_TRANSPORT_TIMEOUT
    )
    return requested is None or deps.clock() - requested > timeout


_background_stop_tasks: set[asyncio.Task[Any]] = set()


async def _run_preempt_stops(
    deps: Deps, jobs: list[Row], *, grace: int, wait: bool = True
) -> None:
    if not jobs:
        return

    async def _run() -> None:
        results = await asyncio.gather(
            *(dispatch.execute_runner_stop(deps, job, "preempted", grace=grace) for job in jobs),
            return_exceptions=True,
        )
        for job, outcome in zip(jobs, results):
            if isinstance(outcome, Exception):
                log.warning("preemption runner stop failed for job %s: %s", job["id"], outcome)

    if wait:
        await _run()
    else:
        task = asyncio.create_task(_run())
        _background_stop_tasks.add(task)
        task.add_done_callback(_background_stop_tasks.discard)


async def preempt_pool_worker(
    deps: Deps,
    pool_worker: Row,
    reason: str,
    *,
    gpu_uuids: set[str] | None = None,
    wait: bool = True,
) -> int:
    """Stop active pool jobs (filtered by ``gpu_uuids`` when provided) with 60 s grace.

    Transitions every targeted job to ``stopping`` and emits ``job_preempting`` up front,
    then sends all runner ``stop`` calls concurrently via ``asyncio.gather`` so multiple
    jobs receive SIGTERM simultaneously rather than waiting serially.

    When ``pool_enabled`` is False and ``gpu_uuids`` is None, queued jobs are also stopped.
    """
    active = await jobs_repo.list_worker_jobs(deps.db, pool_worker["id"], jobs_repo.ACTIVE_STATES)
    uuids_by_idx = gpu_eligibility.uuid_by_index(pool_worker)
    to_stop: list[Row] = []
    stopped = 0
    for job in active:
        if gpu_uuids is not None:
            job_uuids = {uuids_by_idx[i] for i in job["gpu_indices"] if i in uuids_by_idx}
            if not (job_uuids & gpu_uuids):
                continue
        if job["state"] == "stopping":
            continue
        if await dispatch.mark_stopping(
            deps, job, "preempted", grace=dispatch.PREEMPT_GRACE_SECONDS, preempt_reason=reason
        ):
            to_stop.append(job)
        stopped += 1
    if gpu_uuids is None and not pool_worker.get("pool_enabled", True):
        queued = await jobs_repo.list_worker_jobs(deps.db, pool_worker["id"], ("queued", "waiting_for_worker"))
        for job in queued:
            await dispatch.mark_stopping(
                deps, job, "preempted", grace=dispatch.PREEMPT_GRACE_SECONDS, preempt_reason=reason
            )
            stopped += 1
    await _run_preempt_stops(deps, to_stop, grace=dispatch.PREEMPT_GRACE_SECONDS, wait=wait)
    return stopped


async def preempt_for_personal_worker(
    deps: Deps, personal_worker: Row, queued: list[Row], *, wait: bool = True
) -> int:
    """If a personal worker's head GPU job needs GPUs currently held by a paired pool worker,
    preempt just enough pool jobs concurrently to free them."""
    if personal_worker["kind"] != "personal" or personal_worker["status"] == "offline":
        return 0
    owner_id = personal_worker.get("owner_user_id")
    machine_hash = personal_worker.get("machine_id_hash")
    if not owner_id or not machine_hash or not queued:
        return 0
    head = queued[0]
    if head["gpu_count"] <= 0:
        return 0
    free = await dispatch.usable_gpu_indices(deps.db, personal_worker)
    needed = head["gpu_count"] - len(free)
    if needed <= 0:
        return 0
    paired_pools = await workers_repo.find_paired_pool_workers(deps.db, owner_id, machine_hash)
    if not paired_pools:
        return 0
    personal_allocated = await jobs_repo.allocated_gpus(deps.db, personal_worker["id"])
    personal_uuids = set(gpu_eligibility.uuid_by_index(personal_worker).values())
    personal_busy_uuids = {
        gpu["uuid"]
        for gpu in personal_worker["gpus"]
        if gpu.get("index") in personal_allocated and gpu.get("uuid")
    }
    candidate_uuids = personal_uuids - personal_busy_uuids
    to_stop: list[Row] = []
    freed = 0
    for pool_worker in paired_pools:
        pool_uuids_by_idx = gpu_eligibility.uuid_by_index(pool_worker)
        active = await jobs_repo.list_worker_jobs(deps.db, pool_worker["id"], jobs_repo.ACTIVE_STATES)
        for job in active:
            if freed >= needed:
                break
            job_uuids = {pool_uuids_by_idx[i] for i in job["gpu_indices"] if i in pool_uuids_by_idx}
            overlap = job_uuids & candidate_uuids
            if not overlap:
                continue
            if job["state"] == "stopping":
                # Already stopping (probe_job handles overdue re-issue); still counts as freeing GPUs.
                freed += len(overlap)
                continue
            if await dispatch.mark_stopping(
                deps, job, "preempted",
                grace=dispatch.PREEMPT_GRACE_SECONDS,
                preempt_reason="owner_job_queued",
            ):
                to_stop.append(job)
            freed += len(overlap)
    await _run_preempt_stops(deps, to_stop, grace=dispatch.PREEMPT_GRACE_SECONDS, wait=wait)
    return len(to_stop)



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
    if worker["kind"] == "personal":
        await preempt_for_personal_worker(deps, worker, queued, wait=False)
    elif worker["kind"] == "pool":
        pool_host = worker["environment"].get("pool_host")
        owner_active = isinstance(pool_host, dict) and bool(pool_host.get("owner_active"))
        if not worker.get("pool_enabled", True):
            await preempt_pool_worker(deps, worker, reason="pool_disabled", wait=False)
        elif owner_active:
            reason = (pool_host.get("owner_active_reason") if isinstance(pool_host, dict) else None) or "owner_active"
            await preempt_pool_worker(deps, worker, reason=reason, wait=False)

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
