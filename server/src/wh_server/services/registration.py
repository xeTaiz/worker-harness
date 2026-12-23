"""Worker registration on the Tailnet listener (CONTRACTS §5, ARCHITECTURE §7).

Authority comes from the Tailnet identity (WhoIs of the peer address) and, for
ephemeral workers, the lease token; the report body is telemetry only.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ..database import Row, Transaction
from ..deps import Deps
from ..errors import ApiError
from ..ports import TailnetIdentity
from ..repos import groups as groups_repo
from ..repos import jobs as jobs_repo
from ..repos import leases as leases_repo
from ..repos import storages as storages_repo
from ..repos import users as users_repo
from ..repos import workers as workers_repo
from ..tailnet_tags import (
    EPHEMERAL_TAG,
    PERSONAL_TAG_PREFIX,
    POOL_TAG_PREFIX,
    WORKER_TAG_PREFIX,
    personal_tag,
    pool_username_from_tag,
)
from ..views import storage_path_error, storage_path_ok
from . import dispatch
from . import jobs as jobs_service
from . import leases as leases_service
from . import worker_updates

log = logging.getLogger(__name__)

HEARTBEAT_SECONDS = 30

class _Report(BaseModel):
    model_config = ConfigDict(extra="ignore")

class ReportGpu(_Report):
    # The daemon fails closed: an unparsable GPU still appears, with null fields.
    index: int | None = Field(default=None, ge=0)
    uuid: str = Field(default="", max_length=200)
    name: str = Field(default="", max_length=200)
    memory_total_mb: int | None = None
    memory_used_mb: int | None = None
    utilization_percent: float | None = None
    busy: bool | None = None
    workload_process_count: int | None = None
    display_only: bool = False
    activity_valid: bool = False

class ReportCpu(_Report):
    cores: int | None = None
    load1: float | None = None
    used_percent: float | None = None

class ReportSpace(_Report):
    total_gb: float | None = None
    used_gb: float | None = None

class ReportStorage(_Report):
    storage_id: str = Field(min_length=1, max_length=100)
    path: str = Field(min_length=1, max_length=4096)

class ReportLocalVolume(_Report):
    name: str = Field(min_length=1, max_length=100)
    path: str = Field(min_length=1, max_length=4096)
    total_gb: float | None = None
    free_gb: float | None = None

class ReportOverlay(_Report):
    kind: Literal["dir", "image", "tmpfs", "none"]
    size_mb: int | None = Field(default=None, ge=0)
    free_mb: int | None = Field(default=None, ge=0)

class ReportPoolHost(_Report):
    owner_active: bool = False
    owner_active_reason: str | None = Field(default=None, max_length=200)
    memory_limit_mb: int | None = Field(default=None, ge=0)
    oom_kill_count: int | None = Field(default=None, ge=0)
    pool_gpu_uuids: list[str] = Field(default_factory=list, max_length=64)

class ReportActivity(_Report):
    jobs: int = Field(ge=0)
    sessions: int = Field(ge=0)

ENVIRONMENT_FIELDS = (
    "local_volumes", "cache_path", "home_mounts", "overlay", "pool_host",
    "image_revision", "update_supported", "activity",
)

class WorkerReport(_Report):
    worker_id: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=100)
    ssh_user: str = Field(min_length=1, max_length=100)
    harness_dir: str = Field(min_length=1, max_length=4096)
    machine_id_hash: str | None = Field(default=None, max_length=128)
    boot_id: str | None = Field(default=None, max_length=100)
    daemon_version: str | None = Field(default=None, max_length=100)
    gpus: list[ReportGpu] = Field(default_factory=list, max_length=64)
    cpu: ReportCpu = Field(default_factory=ReportCpu)
    ram: ReportSpace = Field(default_factory=ReportSpace)
    disk: ReportSpace = Field(default_factory=ReportSpace)
    storages: list[ReportStorage] = Field(default_factory=list, max_length=256)
    lease_id: str | None = None
    # The daemon refuses to start (e.g. lease GPUs do not match): never ready, lease fails.
    startup_error: str | None = Field(default=None, max_length=2000)
    # Container environment (ENVIRONMENT_FIELDS); None when an older daemon does not report it.
    local_volumes: list[ReportLocalVolume] | None = Field(default=None, max_length=256)
    cache_path: str | None = Field(default=None, max_length=4096)
    home_mounts: list[str] | None = Field(default=None, max_length=256)
    overlay: ReportOverlay | None = None
    pool_host: ReportPoolHost | None = None
    # Image updates (services/worker_updates.py); absent from older daemons.
    image_revision: str | None = Field(default=None, max_length=64)
    update_supported: bool = False
    activity: ReportActivity | None = None
    update_result: worker_updates.UpdateResult | None = None

class RegisterResponse(BaseModel):
    worker_id: str
    kind: str
    group_id: str
    status: str
    heartbeat_seconds: int = HEARTBEAT_SECONDS
    stop_requested: bool
    update: worker_updates.UpdateOrder | None = None

@dataclass(frozen=True)
class Placement:
    """Kind, group and owner derived from the Tailnet tags (and the lease for ephemeral workers)."""

    kind: str
    group_id: str
    owner_user_id: str | None
    lease: Row | None = None

def unknown_node(message: str = "peer is not a registered worker node") -> ApiError:
    return ApiError(403, "UNKNOWN_NODE", message)

class _LeaseFinished(Exception):
    """The lease token is genuine but its lease is over: the worker must stop, not re-register."""

async def _placement(
    deps: Deps, tx: Transaction, identity: TailnetIdentity, report: WorkerReport, lease_token: str | None
) -> Placement:
    now = deps.clock()
    for tag in identity.tags:
        if tag == EPHEMERAL_TAG:
            if not lease_token:
                raise ApiError(401, "LEASE_TOKEN_REQUIRED", "ephemeral workers must present a lease token")
            lease = await leases_service.find_lease_by_token(tx, token=lease_token)
            if lease is None:
                raise ApiError(401, "INVALID_LEASE_TOKEN", "lease token is invalid, finished or expired")
            if lease["worker_id"] != report.worker_id:
                raise ApiError(409, "IDENTITY_CONFLICT", "worker_id does not match the lease's worker")
            if not leases_service.lease_active(lease, now=now):
                raise _LeaseFinished()
            group = await groups_repo.get_personal_group(tx, lease["owner_user_id"])
            assert group is not None, "every user has a personal group"
            return Placement("ephemeral", group["id"], lease["owner_user_id"], lease)
    for tag in identity.tags:
        if tag.startswith(POOL_TAG_PREFIX):
            username = pool_username_from_tag(tag)
            if username is None:
                continue
            group = await groups_repo.get_group_by_tag(tx, personal_tag(username))
            if group is None or group["kind"] != "personal":
                continue
            owner = await users_repo.get_user(tx, group["owner_user_id"])
            if owner is None or owner["disabled"]:
                raise unknown_node("the pool worker's owner is disabled")
            return Placement("pool", group["id"], group["owner_user_id"])
    for tag in identity.tags:
        if tag.startswith(WORKER_TAG_PREFIX) or tag.startswith(PERSONAL_TAG_PREFIX):
            group = await groups_repo.get_group_by_tag(tx, tag)
            if group is None:
                continue
            if group["kind"] == "personal":
                owner = await users_repo.get_user(tx, group["owner_user_id"])
                if owner is None or owner["disabled"]:
                    raise unknown_node("the personal worker's owner is disabled")
                return Placement("personal", group["id"], group["owner_user_id"])
            return Placement("shared", group["id"], None)
    raise unknown_node()

async def _health(
    tx: Transaction, group_id: str, report: WorkerReport, *, kind: str = "shared"
) -> tuple[str, list[str], dict[str, str]]:
    """(status, health_reasons, known observed {storage_id: path}).

    Jobs rely on ``/data/<storage name>``: a required storage reported at another path degrades the
    worker. An optional storage at a wrong path stays storage-scoped (WorkerView ``path_ok`` false)
    and never degrades the worker. Pool workers skip group-required storage checks because pool
    jobs declare their required storages per submission. Either way the storage counts as observed
    (CONTRACTS §5, §7).
    """
    reported = {storage.storage_id: storage.path for storage in report.storages}
    known = await storages_repo.names_by_id(tx, list(reported))
    reasons = [f"unknown storage marker {storage_id} at {path}" for storage_id, path in reported.items() if storage_id not in known]
    if kind == "pool":
        return "online", reasons, {storage_id: path for storage_id, path in reported.items() if storage_id in known}
    required = await storages_repo.list_group_storages(tx, group_id)
    missing = [storage for storage in required if storage["id"] not in known]
    misplaced = [
        storage_path_error(storage["name"], reported[storage["id"]])
        for storage in required
        if storage["id"] in known and not storage_path_ok(storage["name"], reported[storage["id"]])
    ]
    reasons.extend(misplaced)
    reasons.extend(f"missing required storage {storage['name']} ({storage['id']})" for storage in missing)
    status = "degraded" if missing or misplaced else "online"
    return status, reasons, {storage_id: path for storage_id, path in reported.items() if storage_id in known}

async def register(
    deps: Deps, *, peer_ip: str, report: WorkerReport, lease_token: str | None
) -> RegisterResponse:
    identity = await deps.tailnet.whois(peer_ip)
    if identity is None:
        raise unknown_node("peer address has no Tailnet identity")
    now = deps.clock()
    try:
        return await _register(deps, identity, report, lease_token, now)
    except _LeaseFinished:
        # Hand the stop to the worker; its Tailnet node is released once it is offline.
        worker = await workers_repo.get_worker(deps.db, report.worker_id)
        assert worker is not None, "a lease's worker row outlives the lease"
        return RegisterResponse(
            worker_id=worker["id"],
            kind=worker["kind"],
            group_id=worker["group_id"],
            status=worker["status"],
            stop_requested=True,
        )

async def _bind_node(
    tx: Transaction, identity: TailnetIdentity, placement: Placement, worker_id: str, *, now: float
) -> None:
    """One Tailnet node, one schedulable worker (CONTRACTS §5).

    A node already bound to another worker row re-registers under a new worker id when the
    daemon lost its id file but kept its Tailnet state. That rebind is accepted only for the
    same kind, group and owner and only while the old row is offline or has no
    starting/running/stopping job: the old row is superseded (node binding dropped, offline)
    in this transaction. Its active jobs end, because nothing will report for it again; its
    queued jobs stay with it. Anything else is 409 ``IDENTITY_CONFLICT``.
    """
    bound = await workers_repo.get_worker_by_node(tx, identity.node_id)
    if bound is None or bound["id"] == worker_id:
        return
    if (bound["kind"], bound["group_id"], bound["owner_user_id"]) != (
        placement.kind, placement.group_id, placement.owner_user_id,
    ):
        raise ApiError(409, "IDENTITY_CONFLICT", "the Tailnet node is bound to a worker of another group or owner")
    active = await jobs_repo.list_worker_jobs(tx, bound["id"], jobs_repo.ACTIVE_STATES)
    if active and bound["status"] != "offline":
        raise ApiError(409, "IDENTITY_CONFLICT", "the Tailnet node is bound to another worker with running jobs")
    for job in active:
        await dispatch.fail_job_in(tx, job, "the worker returned under a new worker id", now=now)
    await workers_repo.supersede(tx, bound["id"], by_worker_id=worker_id)

async def _register(
    deps: Deps, identity: TailnetIdentity, report: WorkerReport, lease_token: str | None, now: float
) -> RegisterResponse:
    failed_lease: Row | None = None
    async with deps.db.transaction() as tx:
        placement = await _placement(deps, tx, identity, report, lease_token)
        existing = await workers_repo.get_worker(tx, report.worker_id)
        if existing is not None:
            if existing["tailnet_node_id"] not in (None, identity.node_id):
                raise ApiError(409, "IDENTITY_CONFLICT", "worker_id is bound to another Tailnet node")
            if (existing["kind"], existing["group_id"], existing["owner_user_id"]) != (
                placement.kind, placement.group_id, placement.owner_user_id,
            ):
                raise ApiError(409, "IDENTITY_CONFLICT", "worker_id belongs to another group or owner")
        await _bind_node(tx, identity, placement, report.worker_id, now=now)
        if existing is None:
            await workers_repo.insert_worker(
                tx,
                worker_id=report.worker_id,
                name=report.name,
                kind=placement.kind,
                group_id=placement.group_id,
                owner_user_id=placement.owner_user_id,
                now=now,
            )
        status, reasons, observed = await _health(tx, placement.group_id, report, kind=placement.kind)
        if report.startup_error:
            status = "degraded"
            reasons = [f"startup failed: {report.startup_error}", *reasons]
        fields: dict[str, Any] = {
            "tailnet_node_id": identity.node_id,
            "tailnet_hostname": identity.hostname,
            "tailnet_dns_name": identity.dns_name.rstrip("."),
            "tailnet_addresses": identity.addresses,
            "tailnet_tags": identity.tags,
            "ssh_user": report.ssh_user,
            "harness_dir": report.harness_dir,
            "machine_id_hash": report.machine_id_hash,
            "boot_id": report.boot_id,
            "daemon_version": report.daemon_version,
            "status": status,
            "health_reasons": reasons,
            "gpus": [gpu.model_dump() for gpu in report.gpus],
            "cpu": report.cpu.model_dump(),
            "ram": report.ram.model_dump(),
            "disk": report.disk.model_dump(),
            "environment": {
                key: value for key, value in report.model_dump(include=set(ENVIRONMENT_FIELDS)).items()
                if value is not None
            },
        }
        if placement.kind != "ephemeral":
            fields["name"] = report.name
        await workers_repo.record_registration(tx, report.worker_id, fields=fields, now=now)
        await workers_repo.replace_worker_storages(tx, report.worker_id, observed, now=now)
        if placement.lease is not None and report.startup_error:
            await leases_service.finish_lease_in_tx(
                tx, placement.lease, state="failed", scheduler_job_id=None,
                reason=f"worker startup failed: {report.startup_error}", observed_at=None, now=now,
            )
            failed_lease = await leases_repo.get_lease(tx, placement.lease["id"])
        elif placement.lease is not None:
            await leases_service.mark_lease_ready(
                tx, lease_id=placement.lease["id"], worker_id=report.worker_id, now=now
            )
        worker = await workers_repo.get_worker(tx, report.worker_id)
        assert worker is not None
        update = await worker_updates.on_report(tx, worker, report.update_result, now=now)
    if failed_lease is not None:
        await leases_service.after_finish(deps, failed_lease)
        return RegisterResponse(
            worker_id=worker["id"], kind=worker["kind"], group_id=worker["group_id"],
            status=worker["status"], stop_requested=True,
        )
    if worker["kind"] == "pool" and (
        not worker["pool_enabled"]
        or (report.pool_host is not None and report.pool_host.owner_active)
    ):
        try:
            from . import reconcile
            reason = (
                "pool_disabled"
                if not worker["pool_enabled"]
                else (report.pool_host.owner_active_reason or "owner_active")
            )
            await reconcile.preempt_pool_worker(deps, worker, reason=reason, wait=False)

        except Exception:
            log.exception("preemption after registration of pool worker %s failed", report.worker_id)
    else:
        try:
            await jobs_service.on_worker_online(deps, report.worker_id)
        except Exception:
            log.exception("dispatch after registration of worker %s failed", report.worker_id)
    return RegisterResponse(
        worker_id=worker["id"],
        kind=worker["kind"],
        group_id=worker["group_id"],
        status=worker["status"],
        stop_requested=worker["stop_requested"],
        update=update,
    )
