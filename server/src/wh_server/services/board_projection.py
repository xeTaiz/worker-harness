"""The queue rule of a worker and its projection, shared by dispatch, QueueBoard ETAs, reorder
previews and the job board.

Pure functions only (CONTRACTS §4.4). ``claims`` is the rule: which queued jobs start now.
``project`` simulates the same rule over time. A job for exact GPUs waits only for these
GPUs, and no job behind it can take them. A job for any GPUs takes the lowest-index free
ones, and no GPU job behind it starts before it. Queued CPU jobs wait for no other job.
While an image update holds the queue, nothing starts before every running job ended.
Unknown inputs never block the forecast; they are replaced by ``assumed_seconds``
and every placement that depends on an assumption is flagged:

* a running job without an estimate, or past its estimate, ends at
  ``now + assumed_seconds`` (``end_assumed``);
* a queued job without an estimate runs ``assumed_seconds`` (``end_assumed``);
* a GPU busy outside the harness (or with unknown activity) frees at
  ``now + assumed_seconds``;
* a start that waits on an assumed release, comes after an assumed start, or waits
  for an image update (its duration is unknown), is ``start_assumed`` (and so is its end).

Jobs that cannot be projected (worker offline, a target GPU that is no longer reported, more
GPUs than the worker has, or waiting for such a job) are placed at ``now`` with no GPUs and
``blocked`` set.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from ..database import Row
from . import gpu_eligibility

ASSUMED_SECONDS = 3600
HORIZON_SECONDS = 7 * 86400

@dataclass(frozen=True)
class RunningClaim:
    job_id: str
    gpu_indices: tuple[int, ...]
    started_at: float
    expected_seconds: float | None

@dataclass(frozen=True)
class PendingRequest:
    job_id: str
    gpu_count: int
    expected_seconds: float | None
    # Exactly these GPU indices, in this order (an entry is None when the worker no longer
    # reports the GPU), or None for any GPUs.
    gpus: tuple[int | None, ...] | None = None

@dataclass(frozen=True)
class Resources:
    online: bool
    gpu_indices: tuple[int, ...]
    external_busy: frozenset[int] = frozenset()
    # An image update is pending: queued jobs start after every running job ended.
    held: bool = False

@dataclass(frozen=True)
class Placement:
    start: float
    end: float
    start_assumed: bool
    end_assumed: bool
    gpu_indices: tuple[int, ...]
    blocked: bool = False

@dataclass(frozen=True)
class NewJob:
    """Earliest start of a hypothetical 1-GPU job appended (tail) or placed first (head)."""

    tail_start: float | None
    head_start: float | None
    assumed: bool

def pending_requests(queued: list[Row]) -> list[PendingRequest]:
    """The queued jobs of one worker as the queue rule sees them."""
    requests = []
    for job in queued:
        gpus = gpu_eligibility.target_indices(job)
        requests.append(PendingRequest(
            job["id"], job["gpu_count"], job["expected_seconds"], None if gpus is None else tuple(gpus)
        ))
    return requests

def claims(free: Iterable[int], pending: list[PendingRequest]) -> dict[str, tuple[int, ...]]:
    """The requests that start now on the ``free`` GPUs, in queue order, with their GPUs."""
    available = sorted(free)
    started: dict[str, tuple[int, ...]] = {}
    blocked = False
    for request in pending:
        if request.gpu_count == 0:
            started[request.job_id] = ()
        elif blocked:
            continue
        elif request.gpus is not None:
            if all(index in available for index in request.gpus):
                started[request.job_id] = request.gpus
            # Taken now, or reserved until all of them are free.
            available = [index for index in available if index not in request.gpus]
        elif request.gpu_count <= len(available):
            started[request.job_id] = tuple(available[: request.gpu_count])
            available = available[request.gpu_count:]
        else:
            blocked = True
    return started

def _duration(seconds: float | None) -> float | None:
    """A usable estimate in seconds, or None when unknown (missing or not positive)."""
    return float(seconds) if seconds is not None and seconds > 0 else None

def project(
    now: float,
    resources: Resources,
    running: list[RunningClaim],
    pending: list[PendingRequest],
    *,
    assumed_seconds: float = ASSUMED_SECONDS,
) -> dict[str, Placement]:
    """Placement of every running claim and pending request, keyed by job id."""
    free: dict[int, tuple[float, bool]] = {index: (now, False) for index in resources.gpu_indices}
    for index in resources.external_busy:
        if index in free:
            free[index] = (now + assumed_seconds, True)

    placements: dict[str, Placement] = {}
    for claim in running:
        expected = _duration(claim.expected_seconds)
        if expected is not None and claim.started_at + expected >= now:
            end, end_assumed = claim.started_at + expected, False
        else:
            end, end_assumed = now + assumed_seconds, True
        placements[claim.job_id] = Placement(claim.started_at, end, False, end_assumed, claim.gpu_indices)
        for index in claim.gpu_indices:
            if index in free:
                free[index] = (end, end_assumed)

    earliest = max((placement.end for placement in placements.values()), default=now) if resources.held else now
    # Start of the last request for any GPUs: no GPU request behind it starts earlier.
    admission, admission_assumed = earliest, resources.held
    blocked = not resources.online
    for request in pending:
        known = _duration(request.expected_seconds)
        duration = known if known is not None else float(assumed_seconds)
        if request.gpu_count == 0 and resources.online:
            placements[request.job_id] = Placement(
                earliest, earliest + duration, resources.held, resources.held or known is None, ()
            )
            continue
        if request.gpus is None:
            blocked = blocked or request.gpu_count > len(free)
            impossible = blocked
        else:
            impossible = blocked or any(index not in free for index in request.gpus)
            if impossible:  # its other GPUs stay reserved for it
                for index in request.gpus:
                    free.pop(index, None)
        if impossible:
            placements[request.job_id] = Placement(now, now + duration, True, True, (), blocked=True)
            continue
        if request.gpus is None:
            times = sorted(time for time, _ in free.values())
            start = max(admission, times[request.gpu_count - 1])
            chosen = tuple(index for index in sorted(free) if free[index][0] <= start)[: request.gpu_count]
        else:
            start = max(admission, *(free[index][0] for index in request.gpus))
            chosen = request.gpus
        start_assumed = admission_assumed or any(free[index][1] for index in chosen)
        end_assumed = start_assumed or known is None
        end = start + duration
        for index in chosen:
            free[index] = (end, end_assumed)
        placements[request.job_id] = Placement(start, end, start_assumed, end_assumed, chosen)
        if request.gpus is None:
            admission, admission_assumed = start, start_assumed
    return placements

NEW_JOB_ID = "\0new-job"

def new_job(
    now: float,
    resources: Resources,
    running: list[RunningClaim],
    pending: list[PendingRequest],
    gpu_indices: tuple[int, ...] | None = None,
    *,
    assumed_seconds: float = ASSUMED_SECONDS,
) -> NewJob:
    """Where a new 1-GPU job (unknown duration) would start at the tail and at the head
    of the queue, on the best of ``gpu_indices`` (default: every GPU of the worker)."""
    indices = resources.gpu_indices if gpu_indices is None else gpu_indices
    # One job per GPU. They do not affect each other, because each waits only for its own GPU.
    probes = [PendingRequest(f"{NEW_JOB_ID}{index}", 1, None, (index,)) for index in indices]
    starts: list[float | None] = []
    assumed = False
    for order in (pending + probes, probes):  # jobs behind a probe do not affect it
        placements = project(now, resources, running, order, assumed_seconds=assumed_seconds)
        possible = [placements[probe.job_id] for probe in probes if not placements[probe.job_id].blocked]
        best = min(possible, key=lambda placement: (placement.start, placement.start_assumed), default=None)
        starts.append(None if best is None else best.start)
        assumed = assumed or best is None or best.start_assumed
    return NewJob(tail_start=starts[0], head_start=starts[1], assumed=assumed)

def start_delays(
    before: dict[str, Placement], after: dict[str, Placement], job_ids: list[str]
) -> dict[str, float]:
    """Signed start change per job; jobs blocked in either projection are left out."""
    result: dict[str, float] = {}
    for job_id in job_ids:
        old, new = before.get(job_id), after.get(job_id)
        if old is not None and new is not None and not old.blocked and not new.blocked:
            result[job_id] = new.start - old.start
    return result

def nominal_gb(memory_total_mb: float | None) -> int | None:
    """Marketed size in GB: drivers report usable memory slightly below the nominal
    size (A6000: 49140 MiB, 4090: 24564 MiB), so round to the nearest GiB."""
    if memory_total_mb is None or memory_total_mb <= 0:
        return None
    return int(memory_total_mb / 1024 + 0.5)  # half up, like the web client's Math.round

def vram_class(memory_total_mb: float | None) -> str:
    """``<24`` / ``>=24`` / ``>=48`` / ``>=80`` on the nominal size (unknown memory counts as ``<24``)."""
    nominal = nominal_gb(memory_total_mb) or 0
    if nominal >= 80:
        return ">=80"
    if nominal >= 48:
        return ">=48"
    if nominal >= 24:
        return ">=24"
    return "<24"
