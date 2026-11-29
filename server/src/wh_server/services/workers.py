"""Worker visibility, reorder rights, transport records and WorkerView (CONTRACTS §4.3, ARCHITECTURE §6)."""

from __future__ import annotations

import asyncio
from typing import Any

from ..auth.principal import Principal
from ..database import Conn, Row
from ..deps import Deps
from ..ports import WorkerRecord
from ..repos import groups as groups_repo
from ..repos import jobs as jobs_repo
from ..repos import storages as storages_repo
from ..repos import workers as workers_repo
from ..services import leases as leases_service
from . import gpu_eligibility
from ..views import StorageView, storage_path_error, storage_path_ok

OFFLINE_AFTER_SECONDS = 120.0
GPU_VIEW_FIELDS = (
    "index", "uuid", "name", "memory_total_mb", "memory_used_mb", "utilization_percent", "busy",
)

def record_of(row: Row) -> WorkerRecord | None:
    """Transport target of a worker row; None until it registered its SSH user and harness dir."""
    if not (row["tailnet_dns_name"] and row["ssh_user"] and row["harness_dir"]):
        return None
    return WorkerRecord(
        id=row["id"],
        name=row["name"],
        kind=row["kind"],
        dns_name=row["tailnet_dns_name"],
        ssh_user=row["ssh_user"],
        harness_dir=row["harness_dir"],
    )

async def get_worker_record(conn: Conn, worker_id: str) -> WorkerRecord | None:
    row = await workers_repo.get_worker(conn, worker_id)
    return record_of(row) if row else None

async def _visible_row(conn: Conn, principal: Principal, worker_id: str) -> Row | None:
    row = await workers_repo.get_worker(conn, worker_id)
    if row is None:
        return None
    if principal.is_admin or await groups_repo.is_member(conn, row["group_id"], principal.user_id):
        return row
    return None

async def visible_worker(conn: Conn, principal: Principal, worker_id: str) -> WorkerRecord | None:
    """Transport record of a worker the principal may see (admins see all); None otherwise.

    A visible worker that never completed registration has no record and is also None.
    """
    row = await _visible_row(conn, principal, worker_id)
    return record_of(row) if row else None

async def can_reorder(conn: Conn, principal: Principal, worker_id: str) -> bool:
    """Shared/named workers: any group member; personal/ephemeral: the owner; admins always."""
    row = await workers_repo.get_worker(conn, worker_id)
    if row is None:
        return False
    if principal.is_admin:
        return True
    if row["kind"] == "shared":
        return await groups_repo.is_member(conn, row["group_id"], principal.user_id)
    return row["owner_user_id"] == principal.user_id

async def worker_owner_user_id(conn: Conn, worker_id: str) -> str | None:
    row = await workers_repo.get_worker(conn, worker_id)
    return row["owner_user_id"] if row else None

def _storage_entry(storage: Row) -> dict[str, Any]:
    """Observed storage plus its storage-scoped path verdict (CONTRACTS §4.3)."""
    ok = storage_path_ok(storage["name"], storage["path"])
    return {
        **storage,
        "path_ok": ok,
        "path_error": None if ok else storage_path_error(storage["name"], storage["path"]),
    }

# ── WorkerView ────────────────────────────────────────────────────────

async def _worker_view(conn: Conn, principal: Principal, row: Row) -> dict[str, Any]:
    group = await groups_repo.get_group(conn, row["group_id"])
    assert group is not None
    observed = await workers_repo.list_worker_storages(conn, row["id"])
    seen = {storage["storage_id"] for storage in observed}
    required = await storages_repo.list_group_storages(conn, row["group_id"])
    allocated = await jobs_repo.allocated_gpus(conn, row["id"])
    gpus = [
        {
            **{field: gpu.get(field) for field in GPU_VIEW_FIELDS},
            "allocated_job_id": allocated.get(gpu.get("index")),
            "usable": gpu_eligibility.gpu_usable(gpu, allocated),
        }
        for gpu in row["gpus"]
    ]
    show_machine = row["kind"] == "personal" and row["owner_user_id"] == principal.user_id
    lease = await leases_service.lease_view_for_worker(conn, row["id"]) if row["kind"] == "ephemeral" else None
    environment = row["environment"]
    return {
        "id": row["id"],
        "name": row["name"],
        "hostname": workers_repo.worker_hostname(row["kind"], row["id"]),
        "kind": row["kind"],
        "group": {"id": group["id"], "name": group["name"], "kind": group["kind"]},
        "status": row["status"],
        "health_reasons": row["health_reasons"],
        "machine_id_hash": row["machine_id_hash"] if show_machine else None,
        "gpus": gpus,
        # Null until the first heartbeat (a reserved lease worker has no telemetry yet).
        "cpu": {key: row["cpu"].get(key) for key in ("cores", "load1", "used_percent")} if row["cpu"] else None,
        "ram": {key: row["ram"].get(key) for key in ("total_gb", "used_gb")} if row["ram"] else None,
        "storages": [_storage_entry(storage) for storage in observed],
        "missing_storages": [
            StorageView.of(storage).model_dump() for storage in required if storage["id"] not in seen
        ],
        "lease": lease,
        # Container environment; null when the daemon did not report it (older daemons).
        "local_volumes": environment.get("local_volumes"),
        "cache_path": environment.get("cache_path"),
        # The owner's home folder names are private to the owner.
        "home_mounts": environment.get("home_mounts") if show_machine else None,
        "overlay": environment.get("overlay"),
        "last_heartbeat": row["last_heartbeat"],
    }

async def list_worker_views(conn: Conn, principal: Principal) -> list[dict[str, Any]]:
    rows = (
        await workers_repo.list_workers(conn)
        if principal.is_admin
        else await workers_repo.list_workers_in_user_groups(conn, principal.user_id)
    )
    return [await _worker_view(conn, principal, row) for row in rows]

async def get_worker_view(conn: Conn, principal: Principal, worker_id: str) -> dict[str, Any] | None:
    row = await _visible_row(conn, principal, worker_id)
    return await _worker_view(conn, principal, row) if row else None

async def mark_stale_workers_offline(conn: Conn, *, now: float) -> int:
    """Offline sweep: no report for ``OFFLINE_AFTER_SECONDS`` → offline."""
    return await workers_repo.mark_stale_offline(conn, cutoff=now - OFFLINE_AFTER_SECONDS)

SWEEP_INTERVAL_SECONDS = 15.0

async def offline_sweep_loop(deps: Deps) -> None:
    while True:
        await mark_stale_workers_offline(deps.db, now=deps.clock())
        await leases_service.release_finished_lease_nodes(deps)
        await asyncio.sleep(SWEEP_INTERVAL_SECONDS)
