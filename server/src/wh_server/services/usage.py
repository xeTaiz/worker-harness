"""Compute usage derived from durable job times (CONTRACTS §4.4 ``GET /usage``).

Totals are recomputed from ``started_at``/``finished_at`` on every request,
never incremented, so retries and reconciliation cannot double count. Active
jobs count up to now and mark their row ``provisional``. GPU seconds are
allocated GPUs × runtime; CPU job seconds are the runtime of jobs without GPUs.
"""

from __future__ import annotations

from typing import Any

from ..auth.principal import Principal
from ..database import Row
from ..deps import Deps
from ..repos import groups as groups_repo
from ..repos import jobs as jobs_repo

ACTIVE = frozenset(jobs_repo.ACTIVE_STATES)

def job_seconds(row: Row, now: float) -> float:
    end = now if row["state"] in ACTIVE or row["finished_at"] is None else row["finished_at"]
    return max(0.0, end - row["started_at"])

def summarize(rows: list[Row], now: float) -> dict[str, list[dict[str, Any]]]:
    per_user: dict[str, dict[str, Any]] = {}
    per_worker: dict[str, dict[str, Any]] = {}
    for row in rows:
        seconds = job_seconds(row, now)
        active = row["state"] in ACTIVE
        user = per_user.setdefault(row["owner_user_id"], {
            "user_id": row["owner_user_id"], "username": row["owner_username"],
            "gpu_seconds": 0.0, "cpu_job_seconds": 0.0, "jobs": 0, "running_jobs": 0, "provisional": False,
        })
        worker_key = row["worker_id"] or f"deleted:{row['worker_name']}"
        worker = per_worker.setdefault(worker_key, {
            "worker_id": row["worker_id"], "worker_name": row["worker_name"],
            "gpu_seconds": 0.0, "cpu_job_seconds": 0.0, "jobs": 0, "running_jobs": 0, "provisional": False,
        })
        for entry in (user, worker):
            entry["jobs"] += 1
            entry["gpu_seconds"] += seconds * row["gpu_count"]
            if row["gpu_count"] == 0:
                entry["cpu_job_seconds"] += seconds
            if active:
                entry["running_jobs"] += 1
                entry["provisional"] = True
    return {
        "per_user": sorted(per_user.values(), key=lambda entry: entry["username"]),
        "per_worker": sorted(per_worker.values(), key=lambda entry: (entry["worker_name"], entry["worker_id"] or "")),
    }

async def usage(deps: Deps, principal: Principal) -> dict[str, list[dict[str, Any]]]:
    """Admins see everything; users see jobs on workers of their groups (others' rows included)."""
    rows = await jobs_repo.list_started_jobs(deps.db)
    if not principal.is_admin:
        groups = {group["id"] for group in await groups_repo.list_user_groups(deps.db, principal.user_id)}
        rows = [
            row for row in rows
            if row["owner_user_id"] == principal.user_id or row["group_id"] in groups
        ]
    return summarize(rows, deps.clock())
