"""Worker visibility, reorder rights, transport records and WorkerView (CONTRACTS §4.3, ARCHITECTURE §6)."""

from __future__ import annotations

import asyncio
from typing import Any

from ..auth.principal import Principal
from ..database import Conn, Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..ports import WorkerRecord
from ..repos import groups as groups_repo
from ..repos import jobs as jobs_repo
from ..repos import storages as storages_repo
from ..repos import workers as workers_repo
from ..services import leases as leases_service
from . import gpu_eligibility, worker_updates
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

async def is_visible(conn: Conn, principal: Principal, row: Row) -> bool:
    if principal.is_admin:
        return True
    if await groups_repo.is_member(conn, row["group_id"], principal.user_id):
        return True
    if row["kind"] == "pool":
        owner_id = row["owner_user_id"]
        if owner_id == principal.user_id:
            return True
        if owner_id and await groups_repo.share_named_group(conn, principal.user_id, owner_id):
            return True
    return False

async def _visible_row(conn: Conn, principal: Principal, worker_id: str) -> Row | None:
    row = await workers_repo.get_worker(conn, worker_id)
    if row is None:
        return None
    if await is_visible(conn, principal, row):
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
    from . import dispatch
    allocated = await jobs_repo.allocated_gpus(conn, row["id"])
    paired_uuids = await dispatch.paired_claimed_gpu_uuids(conn, row)
    gpus = [
        {
            **{field: gpu.get(field) for field in GPU_VIEW_FIELDS},
            "allocated_job_id": allocated.get(gpu.get("index")),
            "usable": gpu_eligibility.gpu_usable(gpu, allocated, preemptible_uuids=paired_uuids),
        }
        for gpu in row["gpus"]
    ]

    is_owner = row["owner_user_id"] == principal.user_id
    show_machine = row["kind"] in ("personal", "pool") and is_owner
    show_home_mounts = row["kind"] == "personal" and is_owner
    lease = await leases_service.lease_view_for_worker(conn, row["id"]) if row["kind"] == "ephemeral" else None
    environment = row["environment"]
    is_pool = row["kind"] == "pool"
    pool_host = environment.get("pool_host") if is_pool else None
    activity = await worker_updates.activity(conn, row)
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
        "missing_storages": [] if is_pool else [
            StorageView.of(storage).model_dump() for storage in required if storage["id"] not in seen
        ],
        "lease": lease,
        # Container environment; null when the daemon did not report it (older daemons).
        "local_volumes": environment.get("local_volumes"),
        "cache_path": environment.get("cache_path"),
        # The owner's home folder names are private to the owner.
        "home_mounts": environment.get("home_mounts") if show_home_mounts else None,
        "overlay": environment.get("overlay"),
        "pool_enabled": bool(row.get("pool_enabled", True)) if is_pool else None,
        "owner_active": bool(pool_host["owner_active"]) if isinstance(pool_host, dict) and "owner_active" in pool_host else None,
        "owner_active_reason": pool_host.get("owner_active_reason") if isinstance(pool_host, dict) else None,
        "memory_limit_mb": pool_host.get("memory_limit_mb") if isinstance(pool_host, dict) else None,
        "image_revision": environment.get("image_revision"),
        "update_supported": worker_updates.supported(row),
        "activity": activity,
        "update": await worker_updates.update_view(conn, row, activity),
        "last_heartbeat": row["last_heartbeat"],
    }

async def list_worker_views(conn: Conn, principal: Principal) -> list[dict[str, Any]]:
    rows = (
        await workers_repo.list_workers(conn)
        if principal.is_admin
        else await workers_repo.list_workers_visible_to_user(conn, principal.user_id)
    )
    return [await _worker_view(conn, principal, row) for row in rows]

async def set_pool_enabled(
    deps: Deps, principal: Principal, worker_id: str, enabled: bool
) -> dict[str, Any]:
    row = await _visible_row(deps.db, principal, worker_id)
    if row is None:
        raise not_found("worker")
    if row["kind"] != "pool":
        raise ApiError(409, "NOT_POOL_WORKER", "only pool workers can be toggled")
    if not (principal.is_admin or row["owner_user_id"] == principal.user_id):
        raise ApiError(403, "FORBIDDEN", "only the pool worker's owner or an administrator can toggle it")
    async with deps.db.transaction() as tx:
        await workers_repo.set_pool_enabled(tx, worker_id, enabled)
    fresh = await workers_repo.get_worker(deps.db, worker_id)
    assert fresh is not None
    if not enabled:
        from . import reconcile
        await reconcile.preempt_pool_worker(deps, fresh, reason="pool_disabled", wait=False)

    else:
        from . import dispatch
        await dispatch.dispatch_worker(deps, worker_id)
    return await _worker_view(deps.db, principal, fresh)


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
