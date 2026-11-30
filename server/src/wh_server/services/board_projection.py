"""Per-GPU queue projection shared by QueueBoard ETAs, reorder previews and the job board.

Pure functions only (CONTRACTS §4.4). The simulation is strict FIFO with
head-of-line blocking, exactly like dispatch: queued jobs are admitted in order,
never before the job ahead of them, on the lowest-index GPUs free at that time.
Unknown inputs never block the forecast; they are replaced by ``assumed_seconds``
and every placement that depends on an assumption is flagged:

* a running job without an estimate, or past its estimate, ends at
  ``now + assumed_seconds`` (``end_assumed``);
* a queued job without an estimate runs ``assumed_seconds`` (``end_assumed``);
* a GPU busy outside the harness (or with unknown activity) frees at
  ``now + assumed_seconds``;
* a start that waits on an assumed release, or comes after an assumed start,
  is ``start_assumed`` (and so is its end).

Jobs that cannot be projected (worker offline, more GPUs than the worker has,
or behind such a job) are placed at ``now`` with no GPUs and ``blocked`` set.
"""

from __future__ import annotations

from dataclasses import dataclass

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

@dataclass(frozen=True)
class Resources:
    online: bool
    gpu_indices: tuple[int, ...]
    external_busy: frozenset[int] = frozenset()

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

    admission, admission_assumed = now, False
    blocked = not resources.online
    for request in pending:
        known = _duration(request.expected_seconds)
        duration = known if known is not None else float(assumed_seconds)
        if blocked or request.gpu_count > len(free):
            blocked = True
            placements[request.job_id] = Placement(now, now + duration, True, True, (), blocked=True)
            continue
        count = max(request.gpu_count, 0)
        times = sorted(time for time, _ in free.values())
        start = max(admission, times[count - 1]) if count else admission
        chosen = tuple(index for index in sorted(free) if free[index][0] <= start)[:count]
        start_assumed = admission_assumed or any(free[index][1] for index in chosen)
        end_assumed = start_assumed or known is None
        end = start + duration
        for index in chosen:
            free[index] = (end, end_assumed)
        placements[request.job_id] = Placement(start, end, start_assumed, end_assumed, chosen)
        admission, admission_assumed = start, start_assumed
    return placements

NEW_JOB_ID = "\0new-job"

def new_job(
    now: float,
    resources: Resources,
    running: list[RunningClaim],
    pending: list[PendingRequest],
    *,
    assumed_seconds: float = ASSUMED_SECONDS,
) -> NewJob:
    """Where a new 1-GPU job (unknown duration) would start at the tail and at the head."""
    probe = PendingRequest(NEW_JOB_ID, 1, None)
    starts: list[float | None] = []
    assumed = False
    for order in (pending + [probe], [probe] + pending):
        placement = project(now, resources, running, order, assumed_seconds=assumed_seconds)[NEW_JOB_ID]
        if placement.blocked:
            starts.append(None)
            assumed = True
        else:
            starts.append(placement.start)
            assumed = assumed or placement.start_assumed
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

def vram_class(memory_total_mb: float | None) -> str:
    """``<24`` / ``>=24`` / ``>=48`` / ``>=80`` GiB (unknown memory counts as ``<24``)."""
    gib = (memory_total_mb or 0) / 1024
    if gib >= 80:
        return ">=80"
    if gib >= 48:
        return ">=48"
    if gib >= 24:
        return ">=24"
    return "<24"
