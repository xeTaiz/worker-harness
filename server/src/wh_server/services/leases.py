"""Leases: reserved ephemeral workers, their lifecycle and lease tokens (CONTRACTS §4.5).

A lease reserves one ``ephemeral`` worker row in the owner's personal group.
Clients report scheduler observations up to ``starting``; only registration
makes a lease ``ready``. Terminal states (``ended``, ``failed``, ``cancelled``)
stop the worker's jobs, request the worker to stop, revoke the lease token
(terminal leases never authenticate) and best-effort delete the Tailnet node.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from ..auth.credentials import hash_token, new_secret
from ..auth.principal import Principal
from ..database import Conn, IntegrityError, Row, Transaction
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import events as events_repo
from ..repos import groups as groups_repo
from ..repos import leases as leases_repo
from ..repos import workers as workers_repo
from ..tailnet_tags import EPHEMERAL_TAG
from . import jobs as jobs_service

log = logging.getLogger(__name__)

# Execution deadline slack after ``ready``: ``expires_at = ready_at + walltime_seconds + slack``.
READY_SLACK_SECONDS = 300
EXPIRY_INTERVAL_SECONDS = 30.0
MAX_WALLTIME_SECONDS = 30 * 24 * 3600
DEFAULT_MAX_PENDING_SECONDS = 86400

LeaseState = Literal[
    "reserved", "submitted", "pending", "starting", "ready", "ending", "ended", "failed", "cancelled"
]
TERMINAL_STATES = frozenset(leases_repo.TERMINAL_STATES)
# Client-reportable progress states and their order; ``ready``/``ending`` rank above them.
_PROGRESS_RANK = {"reserved": 0, "submitted": 1, "pending": 2, "starting": 3, "ready": 4, "ending": 5}
CLIENT_PROGRESS_STATES = frozenset({"submitted", "pending", "starting"})


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SlurmSpec(_Strict):
    cluster: str = Field(min_length=1, max_length=200)
    partition: str = Field(min_length=1, max_length=200)
    account: str | None = Field(default=None, max_length=200)
    qos: str | None = Field(default=None, max_length=200)


class LeaseSpec(_Strict):
    name: str = Field(min_length=1, max_length=100)
    launcher: Literal["slurm", "local"]
    gpu_count: int = Field(ge=0, le=64)
    cpus: int | None = Field(default=None, ge=1)
    memory_mb: int | None = Field(default=None, ge=1)
    walltime_seconds: int = Field(ge=60, le=MAX_WALLTIME_SECONDS)
    # Scheduler wait budget before ``ready``; also the lifetime of the join key.
    max_pending_seconds: int = Field(default=DEFAULT_MAX_PENDING_SECONDS, ge=60, le=MAX_WALLTIME_SECONDS)
    slurm: SlurmSpec | None = None


class InitialJob(_Strict):
    name: str = Field(min_length=1, max_length=200)
    command: str = Field(min_length=1)
    gpu_count: int = Field(ge=0, le=64)
    cwd: str | None = None
    expected_seconds: float | None = Field(default=None, gt=0)


class LeaseCreate(_Strict):
    request_id: str = Field(min_length=1, max_length=200)
    token_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    spec: LeaseSpec
    initial_job: InitialJob | None = None


class LeaseObservation(_Strict):
    state: LeaseState
    scheduler_job_id: str | None = Field(default=None, max_length=200)
    reason: str | None = Field(default=None, max_length=2000)
    observed_at: float


def _spec_json(spec: LeaseSpec) -> str:
    return json.dumps(spec.model_dump(), sort_keys=True, separators=(",", ":"))


def lease_view(row: Row) -> dict[str, Any]:
    """``LeaseView`` of a lease row from ``repos.leases``."""
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "owner": {"id": row["owner_user_id"], "username": row["owner_username"]},
        "spec": json.loads(row["spec"]),
        "state": row["state"],
        "scheduler_job_id": row["scheduler_job_id"],
        "reason": row["reason"],
        "created_at": row["created_at"],
        "ready_at": row["ready_at"],
        "finished_at": row["finished_at"],
        "expires_at": row["expires_at"],
    }


def _grant(deps: Deps, row: Row) -> dict[str, Any]:
    return {
        "lease": lease_view(row),
        "worker_id": row["worker_id"],
        "hostname": workers_repo.worker_hostname("ephemeral", row["worker_id"]),
        "authkey": row["authkey"],
        "tags": [EPHEMERAL_TAG],
        "login_server": deps.config.headscale_url,
        "orchestrator_registration_url": deps.config.registration_url,
        "initial_job_id": row["initial_job_id"],
    }


async def _same_request(conn: Conn, row: Row, req: LeaseCreate) -> bool:
    if row["token_hash"] != req.token_hash or row["spec"] != _spec_json(req.spec):
        return False
    if row["initial_job_id"] is None:
        return req.initial_job is None
    stored = await leases_repo.get_initial_job_spec(conn, row["initial_job_id"])
    if stored is None or req.initial_job is None:
        return False
    return InitialJob.model_validate(stored) == req.initial_job


async def _replay(deps: Deps, row: Row, req: LeaseCreate) -> tuple[dict[str, Any], bool]:
    if not await _same_request(deps.db, row, req):
        raise ApiError(409, "IDEMPOTENCY_CONFLICT", "request_id was used with a different request")
    if row["state"] == "reserved" and row["authkey"] == leases_repo.MINTING:
        raise ApiError(409, "LEASE_REQUEST_IN_PROGRESS", "this request is still being processed; retry")
    if row["state"] != "reserved" or row["authkey"] is None:
        raise ApiError(409, "LEASE_ALREADY_STARTED", "the lease has progressed past reserved")
    return _grant(deps, row), False


async def _reserve(
    tx: Transaction,
    *,
    owner_user_id: str,
    request_id: str,
    spec: LeaseSpec,
    token_hash: str,
    authkey: str | None,
    now: float,
) -> tuple[str, str]:
    """Insert the ephemeral worker and its reserved lease; returns (lease id, worker id)."""
    group = await groups_repo.get_personal_group(tx, owner_user_id)
    if group is None:
        raise ApiError(409, "NO_PERSONAL_GROUP", "the owner has no personal worker group")
    worker_id = str(uuid.uuid4())
    lease_id = str(uuid.uuid4())
    await leases_repo.insert_ephemeral_worker(
        tx, worker_id=worker_id, name=spec.name, group_id=group["id"], owner_user_id=owner_user_id, now=now
    )
    await leases_repo.insert_lease(
        tx,
        lease_id=lease_id,
        worker_id=worker_id,
        owner_user_id=owner_user_id,
        launcher=spec.launcher,
        request_id=request_id,
        spec_json=_spec_json(spec),
        token_hash=token_hash,
        authkey=authkey,
        now=now,
        expires_at=now + spec.max_pending_seconds,
    )
    return lease_id, worker_id


async def create_lease(deps: Deps, principal: Principal, req: LeaseCreate) -> tuple[dict[str, Any], bool]:
    """Reserve a lease for the principal; returns (LeaseGrant, created). Replays by request_id.

    The request is claimed first (lease row with ``authkey = MINTING``, unique per owner and
    request id), so concurrent duplicates lose at the database before any key exists; only the
    winner mints the Headscale key and completes the claim once. A Headscale failure removes
    the claim (502 ``HEADSCALE_UNAVAILABLE``, nothing reserved).
    """
    existing = await leases_repo.get_lease_by_request(deps.db, principal.user_id, req.request_id)
    if existing is not None:
        return await _replay(deps, existing, req)
    now = deps.clock()
    try:
        async with deps.db.transaction() as tx:
            lease_id, worker_id = await _reserve(
                tx,
                owner_user_id=principal.user_id,
                request_id=req.request_id,
                spec=req.spec,
                token_hash=req.token_hash,
                authkey=leases_repo.MINTING,
                now=now,
            )
            if req.initial_job is not None:
                job_id = await jobs_service.create_waiting_job(
                    tx,
                    owner_user_id=principal.user_id,
                    actor_id=principal.actor_id,
                    worker_id=worker_id,
                    lease_id=lease_id,
                    spec=req.initial_job.model_dump(exclude_none=True),
                    now=now,
                )
                await leases_repo.set_initial_job(tx, lease_id, job_id)
    except IntegrityError:
        existing = await leases_repo.get_lease_by_request(deps.db, principal.user_id, req.request_id)
        if existing is not None:
            return await _replay(deps, existing, req)
        raise ApiError(409, "LEASE_TOKEN_REUSED", "token_hash is already bound to another lease") from None
    try:
        await deps.headscale.ensure_tag(EPHEMERAL_TAG)
        authkey = await deps.headscale.create_preauth_key(
            tags=[EPHEMERAL_TAG],
            ephemeral=True,
            reusable=False,
            expires_in_seconds=req.spec.max_pending_seconds,
        )
    except BaseException:
        async with deps.db.transaction() as tx:
            await leases_repo.delete_claim(tx, lease_id)
        raise
    async with deps.db.transaction() as tx:
        completed = await leases_repo.complete_claim(tx, lease_id, authkey)
        row = await leases_repo.get_lease(tx, lease_id)
    if not completed or row is None:
        # The claim was expired as interrupted meanwhile; the unused key just expires.
        raise ApiError(409, "LEASE_ALREADY_STARTED", "the lease request was abandoned; use a new request_id")
    return _grant(deps, row), True


async def create_local_lease_for_install(
    deps: Deps, tx: Transaction, *, owner_user_id: str, actor_id: str, spec: dict[str, Any], now: float
) -> tuple[dict[str, Any], str]:
    """Reserve a lease for an ephemeral install inside the caller's transaction.

    The server generates the lease token (returned in plaintext once). No
    pre-auth key is stored: the installer bundle carries its own. ``actor_id``
    is the installing credential (part of the cross-slice contract; leases do
    not record actors).
    """
    del deps, actor_id
    lease_spec = LeaseSpec.model_validate(spec)
    token = new_secret()
    lease_id, _ = await _reserve(
        tx,
        owner_user_id=owner_user_id,
        request_id=f"install:{uuid.uuid4()}",
        spec=lease_spec,
        token_hash=hash_token(token),
        authkey=None,
        now=now,
    )
    row = await leases_repo.get_lease(tx, lease_id)
    assert row is not None
    return lease_view(row), token


async def find_lease_by_token(conn: Conn, *, token: str) -> Row | None:
    """The lease a token belongs to, in any state (registration tells finished leases to stop)."""
    return await leases_repo.get_lease_by_token_hash(conn, hash_token(token))


def lease_active(row: Row, *, now: float) -> bool:
    return row["state"] not in TERMINAL_STATES and row["expires_at"] > now


async def authenticate_lease(conn: Conn, *, token: str, now: float) -> Row | None:
    """The lease row of a valid lease token: known, not terminal, not expired."""
    row = await find_lease_by_token(conn, token=token)
    return row if row is not None and lease_active(row, now=now) else None


async def mark_lease_ready(tx: Transaction, *, lease_id: str, worker_id: str, now: float) -> None:
    """First registration of the lease worker: ready + ``worker_ready`` event; no-op otherwise."""
    if not await leases_repo.mark_ready(tx, lease_id, worker_id, now=now, slack_seconds=READY_SLACK_SECONDS):
        return
    row = await leases_repo.get_lease(tx, lease_id)
    assert row is not None
    await events_repo.append_event(
        tx,
        user_id=row["owner_user_id"],
        type="worker_ready",
        now=now,
        worker_id=worker_id,
        lease_id=lease_id,
        details={"name": json.loads(row["spec"])["name"]},
    )


async def lease_view_for_worker(conn: Conn, worker_id: str) -> dict[str, Any] | None:
    row = await leases_repo.get_lease_by_worker(conn, worker_id)
    return lease_view(row) if row else None


async def list_leases(deps: Deps, principal: Principal) -> list[dict[str, Any]]:
    return [lease_view(row) for row in await leases_repo.list_owner_leases(deps.db, principal.user_id)]


async def _visible(conn: Conn, principal: Principal, lease_id: str) -> Row:
    row = await leases_repo.get_lease(conn, lease_id)
    if row is None or not (principal.is_admin or row["owner_user_id"] == principal.user_id):
        raise not_found("lease")
    return row


async def get_lease(deps: Deps, principal: Principal, lease_id: str) -> dict[str, Any]:
    return lease_view(await _visible(deps.db, principal, lease_id))


def _invalid(current: str, target: str) -> ApiError:
    return ApiError(409, "INVALID_TRANSITION", f"lease cannot go from {current} to {target}")


async def observe_lease(
    deps: Deps, principal: Principal, lease_id: str, obs: LeaseObservation
) -> dict[str, Any]:
    """Apply a client observation (owner only); terminal states trigger the stop effects."""
    now = deps.clock()
    async with deps.db.transaction() as tx:
        row = await leases_repo.get_lease(tx, lease_id)
        if row is None or row["owner_user_id"] != principal.user_id:
            raise not_found("lease")
        current, target = row["state"], obs.state
        if current in TERMINAL_STATES:
            if current != target:
                raise _invalid(current, target)
            return lease_view(row)
        if target in CLIENT_PROGRESS_STATES:
            if _PROGRESS_RANK[target] < _PROGRESS_RANK[current]:
                raise _invalid(current, target)
            await leases_repo.record_observation(
                tx,
                lease_id,
                state=target,
                scheduler_job_id=obs.scheduler_job_id,
                reason=obs.reason,
                observed_at=obs.observed_at,
                now=now,
            )
            terminal = False
        elif target in TERMINAL_STATES:
            await finish_lease_in_tx(
                tx, row, state=target, scheduler_job_id=obs.scheduler_job_id,
                reason=obs.reason, observed_at=obs.observed_at, now=now,
            )
            terminal = True
        else:
            raise _invalid(current, target)
        updated = await leases_repo.get_lease(tx, lease_id)
    assert updated is not None
    if terminal:
        await after_finish(deps, updated)
    return lease_view(updated)


async def finish_lease_in_tx(
    tx: Transaction,
    row: Row,
    *,
    state: str,
    scheduler_job_id: str | None,
    reason: str | None,
    observed_at: float | None,
    now: float,
) -> None:
    await leases_repo.finish_lease(
        tx, row["id"], state=state, scheduler_job_id=scheduler_job_id, reason=reason,
        observed_at=observed_at, now=now,
    )
    await leases_repo.request_worker_stop(tx, row["worker_id"])
    await events_repo.append_event(
        tx,
        user_id=row["owner_user_id"],
        type="lease_failed" if state == "failed" else "lease_ended",
        now=now,
        worker_id=row["worker_id"],
        lease_id=row["id"],
        details={"state": state, "reason": reason if reason is not None else row["reason"]},
    )


async def after_finish(deps: Deps, row: Row) -> None:
    """Post-commit effects of a terminal lease: stop jobs, and drop the Tailnet node of a worker
    that is already offline. An online worker keeps its node until it has seen ``stop_requested``
    on its next registration and gone offline (``release_finished_lease_nodes``); deleting it now
    would cut it off from the registration listener and leave it running until walltime."""
    reason = f"lease {row['state']}" + (f": {row['reason']}" if row["reason"] else "")
    try:
        await jobs_service.stop_jobs_on_worker(deps, row["worker_id"], reason)
    except Exception:
        log.warning("could not stop jobs of lease %s", row["id"], exc_info=True)
    await release_finished_lease_nodes(deps, worker_id=row["worker_id"])


async def release_finished_lease_nodes(deps: Deps, *, worker_id: str | None = None) -> int:
    """Delete the Tailnet nodes of offline, stop-requested ephemeral workers (best-effort; Headscale
    also drops ephemeral nodes on its own once they are offline). Returns the nodes deleted."""
    count = 0
    for worker in await leases_repo.list_releasable_nodes(deps.db, worker_id=worker_id):
        try:
            await deps.headscale.delete_node(worker["tailnet_node_id"])
        except Exception:
            log.warning("could not delete Tailnet node %s of worker %s", worker["tailnet_node_id"],
                        worker["id"], exc_info=True)
            continue
        await leases_repo.clear_node_id(deps.db, worker["id"], worker["tailnet_node_id"])
        count += 1
    return count


async def expire_leases(deps: Deps) -> int:
    """One expiry pass: non-terminal leases past ``expires_at`` end with reason ``expired`` (before
    ``ready`` that is the ``max_pending_seconds`` admission deadline, after it the execution
    deadline). Claims whose key minting was interrupted end the same way."""
    count = 0
    for lease_id in await leases_repo.list_expired_ids(deps.db, now=deps.clock()):
        now = deps.clock()
        async with deps.db.transaction() as tx:
            row = await leases_repo.get_lease(tx, lease_id)
            if row is None or row["state"] in TERMINAL_STATES:
                continue
            interrupted = (
                row["state"] == "reserved" and row["authkey"] == leases_repo.MINTING
                and row["created_at"] <= now - leases_repo.MINTING_STALE_SECONDS
            )
            if row["expires_at"] > now and not interrupted:
                continue
            await finish_lease_in_tx(
                tx, row, state="ended", scheduler_job_id=None, reason="expired", observed_at=None, now=now
            )
            updated = await leases_repo.get_lease(tx, lease_id)
        assert updated is not None
        await after_finish(deps, updated)
        count += 1
    return count


async def lease_expiry_loop(deps: Deps) -> None:
    while True:
        await expire_leases(deps)
        await asyncio.sleep(EXPIRY_INTERVAL_SECONDS)
