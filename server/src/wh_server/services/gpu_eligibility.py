"""The single GPU eligibility predicate (CONTRACTS §4.3 ``Gpu.usable``).

A reported GPU is *usable* for a new harness job only when the worker's
telemetry proves it idle (``activity_valid`` true and ``busy`` exactly false),
it carries a device UUID (jobs address GPUs by UUID, never by an ordinal that
can differ inside a constrained allocation) and no active harness job claims
it. Unknown activity (``busy`` null) never counts as free. Dispatch, the queue
forecast and ``WorkerView`` all use this module so they cannot disagree.
"""

from __future__ import annotations

from collections.abc import Container
from typing import Any

from ..database import Row


def gpu_usable(
    gpu: dict[str, Any],
    allocated: Container[int],
    *,
    preemptible_uuids: Container[str] = (),
) -> bool:
    index = gpu.get("index")
    uuid = gpu.get("uuid")
    return (
        isinstance(index, int)
        and isinstance(uuid, str)
        and bool(uuid)
        and uuid not in preemptible_uuids
        and gpu.get("activity_valid") is True
        and gpu.get("busy") is False
        and index not in allocated
    )


def gpu_free_after_preempt(
    gpu: dict[str, Any],
    allocated: Container[int],
    preemptible_uuids: Container[str],
) -> bool:
    """Whether this GPU is either already usable or will become free once paired pool jobs stop."""
    index = gpu.get("index")
    uuid = gpu.get("uuid")
    if not (isinstance(index, int) and isinstance(uuid, str) and bool(uuid)):
        return False
    if index in allocated:
        return False
    if uuid in preemptible_uuids:
        return True
    return gpu.get("activity_valid") is True and gpu.get("busy") is False



def reported_indices(worker_row: Row) -> list[int]:
    """Sorted indices of every GPU the worker reports (usable or not)."""
    return sorted({gpu["index"] for gpu in worker_row["gpus"] if isinstance(gpu.get("index"), int)})


def usable_indices(worker_row: Row, allocated: Container[int]) -> list[int]:
    """Sorted indices of the worker's usable GPUs."""
    return sorted({gpu["index"] for gpu in worker_row["gpus"] if gpu_usable(gpu, allocated)})


def uuid_by_index(worker_row: Row) -> dict[int, str]:
    """Reported device UUID per GPU index (GPUs without a UUID are omitted)."""
    return {
        gpu["index"]: gpu["uuid"]
        for gpu in worker_row["gpus"]
        if isinstance(gpu.get("index"), int) and isinstance(gpu.get("uuid"), str) and gpu["uuid"]
    }

def target_indices(job: Row) -> list[int | None] | None:
    """Current indices of the GPUs that a job targets, in its order (``None``: the worker no
    longer reports that GPU), or ``None`` for a job that takes any GPUs."""
    if job["target_gpu_uuids"] is None:
        return None
    index_by_uuid = {uuid: index for index, uuid in uuid_by_index({"gpus": job["worker_gpus"]}).items()}
    return [index_by_uuid.get(uuid) for uuid in job["target_gpu_uuids"]]
