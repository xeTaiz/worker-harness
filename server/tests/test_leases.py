"""Leases: reservation, idempotency, transitions, terminal effects, tokens, expiry (CONTRACTS §4.5)."""

from __future__ import annotations

import asyncio
import hashlib
from typing import Any

import httpx
import pytest
from conftest import Identities, bearer

from wh_server.database import Row
from wh_server.deps import Deps
from wh_server.errors import HeadscaleError
from wh_server.repos import groups as groups_repo
from wh_server.services import leases as leases_service
from wh_server.testing.fakes import PreauthKeyCall

TOKEN = "lease-token-secret"
SPEC: dict[str, Any] = {
    "name": "gpu-box",
    "launcher": "slurm",
    "gpu_count": 1,
    "walltime_seconds": 7200,
    "slurm": {"cluster": "c1", "partition": "gpu"},
}


def sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def lease_body(request_id: str = "req-1", token: str = TOKEN, **extra: Any) -> dict[str, Any]:
    return {"request_id": request_id, "token_hash": sha(token), "spec": SPEC, **extra}


@pytest.fixture
async def alice(identities: Identities) -> tuple[Row, dict[str, str]]:
    user = await identities.user("alice")
    _, token = await identities.api_key(user)
    return user, bearer(token)


async def create(control: httpx.AsyncClient, headers: dict[str, str], **kw: Any) -> httpx.Response:
    return await control.post("/api/v1/leases", json=lease_body(**kw), headers=headers)


async def test_create_reserves_ephemeral_worker_in_personal_group(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    user, headers = alice
    response = await create(control, headers)
    assert response.status_code == 201, response.text
    grant = response.json()
    assert grant["authkey"] == "hskey-1"
    assert grant["tags"] == ["tag:wh-ephemeral"]
    assert grant["login_server"] == deps.config.headscale_url
    assert grant["orchestrator_registration_url"] == deps.config.registration_url
    assert grant["initial_job_id"] is None
    lease = grant["lease"]
    assert lease["state"] == "reserved"
    assert lease["owner"] == {"id": user["id"], "username": "alice"}
    assert lease["spec"]["name"] == "gpu-box"
    # Before ready the deadline is the admission budget (default max_pending_seconds).
    assert lease["spec"]["max_pending_seconds"] == 86400
    assert lease["expires_at"] == deps.clock() + 86400
    assert grant["hostname"] == "wh-ephemeral-" + grant["worker_id"].replace("-", "")[:8]
    assert deps.headscale.preauth_keys == [  # type: ignore[attr-defined]
        PreauthKeyCall(("tag:wh-ephemeral",), True, False, 86400)
    ]
    assert "tag:wh-ephemeral" in deps.headscale.tags  # type: ignore[attr-defined]
    worker = await deps.db.fetchone("SELECT * FROM workers WHERE id=?", (grant["worker_id"],))
    personal = await groups_repo.get_personal_group(deps.db, user["id"])
    assert worker is not None and personal is not None
    assert worker["kind"] == "ephemeral"
    assert worker["group_id"] == personal["id"]
    assert worker["owner_user_id"] == user["id"]
    assert worker["status"] == "offline"
    assert worker["name"] == "gpu-box"


async def test_replay_conflict_and_already_started(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    _, headers = alice
    first = (await create(control, headers)).json()
    replay = await create(control, headers)
    assert replay.status_code == 200
    assert replay.json() == first
    assert len(deps.headscale.preauth_keys) == 1  # type: ignore[attr-defined]

    conflict = await create(control, headers, token="other-token")
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"

    patched = await control.patch(
        f"/api/v1/leases/{first['lease']['id']}",
        json={"state": "submitted", "scheduler_job_id": "123", "observed_at": deps.clock()},
        headers=headers,
    )
    assert patched.status_code == 200
    started = await create(control, headers)
    assert started.status_code == 409
    assert started.json()["detail"]["code"] == "LEASE_ALREADY_STARTED"


async def test_request_ids_are_per_owner(
    control: httpx.AsyncClient, identities: Identities, alice: tuple[Row, dict[str, str]]
) -> None:
    _, headers = alice
    bob = await identities.user("bob")
    _, bob_token = await identities.api_key(bob)
    assert (await create(control, headers)).status_code == 201
    assert (await create(control, bearer(bob_token), token="bob-token")).status_code == 201


async def test_initial_job_waits_for_worker(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    user, headers = alice
    initial = {"name": "train", "command": "python train.py", "gpu_count": 1}
    response = await create(control, headers, initial_job=initial)
    assert response.status_code == 201, response.text
    grant = response.json()
    job = await deps.db.fetchone("SELECT * FROM jobs WHERE id=?", (grant["initial_job_id"],))
    assert job is not None
    assert job["state"] == "waiting_for_worker"
    assert job["worker_id"] == grant["worker_id"]
    assert job["lease_id"] == grant["lease"]["id"]
    assert job["owner_user_id"] == user["id"]
    assert (await create(control, headers, initial_job=initial)).status_code == 200
    changed = {**initial, "command": "python other.py"}
    conflict = await create(control, headers, initial_job=changed)
    assert conflict.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"


async def test_get_and_list_visibility(
    control: httpx.AsyncClient, identities: Identities, alice: tuple[Row, dict[str, str]]
) -> None:
    _, headers = alice
    lease_id = (await create(control, headers)).json()["lease"]["id"]
    bob = await identities.user("bob")
    _, bob_token = await identities.api_key(bob)
    assert (await control.get(f"/api/v1/leases/{lease_id}", headers=bearer(bob_token))).status_code == 404
    assert (await control.get("/api/v1/leases", headers=bearer(bob_token))).json() == []
    patch = await control.patch(
        f"/api/v1/leases/{lease_id}",
        json={"state": "cancelled", "observed_at": 1.0},
        headers=bearer(bob_token),
    )
    assert patch.status_code == 404
    mine = await control.get("/api/v1/leases", headers=headers)
    assert [lease["id"] for lease in mine.json()] == [lease_id]
    assert (await control.get(f"/api/v1/leases/{lease_id}", headers=headers)).json()["state"] == "reserved"
    root = await identities.admin()
    session = await identities.web_session(root)
    admin_view = await control.get(f"/api/v1/leases/{lease_id}", headers=session.headers)
    assert admin_view.status_code == 200


async def _observe(
    control: httpx.AsyncClient, headers: dict[str, str], lease_id: str, state: str, **extra: Any
) -> httpx.Response:
    body = {"state": state, "observed_at": 1_800_000_000.0, **extra}
    return await control.patch(f"/api/v1/leases/{lease_id}", json=body, headers=headers)


async def test_client_transitions(
    control: httpx.AsyncClient, alice: tuple[Row, dict[str, str]]
) -> None:
    _, headers = alice
    lease_id = (await create(control, headers)).json()["lease"]["id"]
    assert (await _observe(control, headers, lease_id, "ready")).json()["detail"]["code"] == "INVALID_TRANSITION"
    assert (await _observe(control, headers, lease_id, "ending")).status_code == 409
    pending = await _observe(control, headers, lease_id, "pending", scheduler_job_id="42")
    assert pending.status_code == 200
    assert pending.json()["scheduler_job_id"] == "42"
    assert (await _observe(control, headers, lease_id, "pending")).status_code == 200
    backwards = await _observe(control, headers, lease_id, "submitted")
    assert backwards.status_code == 409
    assert backwards.json()["detail"]["code"] == "INVALID_TRANSITION"
    starting = await _observe(control, headers, lease_id, "starting")
    assert starting.json()["state"] == "starting"
    assert starting.json()["scheduler_job_id"] == "42"
    ended = await _observe(control, headers, lease_id, "ended", reason="walltime")
    assert ended.json()["state"] == "ended"
    assert ended.json()["finished_at"] is not None
    assert (await _observe(control, headers, lease_id, "ended")).status_code == 200
    assert (await _observe(control, headers, lease_id, "starting")).status_code == 409
    assert (await _observe(control, headers, lease_id, "failed")).status_code == 409


async def _events(deps: Deps, user_id: str) -> list[Row]:
    return await deps.db.fetchall("SELECT * FROM events WHERE user_id=? ORDER BY sequence", (user_id,))


async def test_terminal_effects(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    user, headers = alice
    grant = (await create(control, headers, initial_job={"name": "j", "command": "true", "gpu_count": 0})).json()
    lease_id, worker_id = grant["lease"]["id"], grant["worker_id"]
    await deps.db.execute("UPDATE workers SET tailnet_node_id='node-7' WHERE id=?", (worker_id,))
    assert await leases_service.authenticate_lease(deps.db, token=TOKEN, now=deps.clock()) is not None

    failed = await _observe(control, headers, lease_id, "failed", reason="sbatch rejected")
    assert failed.status_code == 200
    assert failed.json()["reason"] == "sbatch rejected"

    events = await _events(deps, user["id"])
    assert [(e["type"], e["lease_id"], e["worker_id"]) for e in events][0] == (
        "lease_failed", lease_id, worker_id
    )
    assert "job_stopped" in [e["type"] for e in events]
    worker = await deps.db.fetchone("SELECT stop_requested FROM workers WHERE id=?", (worker_id,))
    assert worker is not None and worker["stop_requested"] == 1
    assert await leases_service.authenticate_lease(deps.db, token=TOKEN, now=deps.clock()) is None
    assert deps.headscale.deleted_nodes == ["node-7"]  # type: ignore[attr-defined]
    job = await deps.db.fetchone("SELECT state FROM jobs WHERE id=?", (grant["initial_job_id"],))
    assert job is not None and job["state"] == "stopped"
    stored = await deps.db.fetchone("SELECT authkey FROM leases WHERE id=?", (lease_id,))
    assert stored is not None and stored["authkey"] is None


async def test_online_worker_keeps_its_node_until_offline(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    _, headers = alice
    grant = (await create(control, headers)).json()
    lease_id, worker_id = grant["lease"]["id"], grant["worker_id"]
    await deps.db.execute(
        "UPDATE workers SET tailnet_node_id='node-8', status='online' WHERE id=?", (worker_id,)
    )
    assert (await _observe(control, headers, lease_id, "ended")).status_code == 200
    # Deleting the node now would cut the worker off before it sees ``stop_requested``.
    assert deps.headscale.deleted_nodes == []  # type: ignore[attr-defined]
    assert await leases_service.release_finished_lease_nodes(deps) == 0

    await deps.db.execute("UPDATE workers SET status='offline' WHERE id=?", (worker_id,))
    assert await leases_service.release_finished_lease_nodes(deps) == 1
    assert deps.headscale.deleted_nodes == ["node-8"]  # type: ignore[attr-defined]
    assert await leases_service.release_finished_lease_nodes(deps) == 0


async def test_cancel_without_node_skips_delete(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    user, headers = alice
    lease_id = (await create(control, headers)).json()["lease"]["id"]
    assert (await _observe(control, headers, lease_id, "cancelled")).json()["state"] == "cancelled"
    assert deps.headscale.deleted_nodes == []  # type: ignore[attr-defined]
    assert [e["type"] for e in await _events(deps, user["id"])] == ["lease_ended"]


async def test_authenticate_lease_cases(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    _, headers = alice
    grant = (await create(control, headers)).json()
    now = deps.clock()
    row = await leases_service.authenticate_lease(deps.db, token=TOKEN, now=now)
    assert row is not None and row["id"] == grant["lease"]["id"]
    assert row["worker_id"] == grant["worker_id"]
    assert await leases_service.authenticate_lease(deps.db, token="wrong", now=now) is None
    expires_at = grant["lease"]["expires_at"]
    assert await leases_service.authenticate_lease(deps.db, token=TOKEN, now=expires_at) is None
    assert await leases_service.authenticate_lease(deps.db, token=TOKEN, now=expires_at - 1) is not None


async def test_mark_ready_and_worker_view(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    user, headers = alice
    grant = (await create(control, headers)).json()
    lease_id, worker_id = grant["lease"]["id"], grant["worker_id"]
    deps.clock.advance(10)  # type: ignore[attr-defined]
    async with deps.db.transaction() as tx:
        await leases_service.mark_lease_ready(tx, lease_id=lease_id, worker_id=worker_id, now=deps.clock())
    async with deps.db.transaction() as tx:
        await leases_service.mark_lease_ready(tx, lease_id=lease_id, worker_id=worker_id, now=deps.clock())
    view = await leases_service.lease_view_for_worker(deps.db, worker_id)
    assert view is not None
    assert view["state"] == "ready"
    assert view["ready_at"] == deps.clock()
    # The execution deadline starts at ready, not at reservation.
    assert view["expires_at"] == deps.clock() + 7200 + 300
    assert [e["type"] for e in await _events(deps, user["id"])] == ["worker_ready"]
    assert await leases_service.lease_view_for_worker(deps.db, "nope") is None
    # Replays after ready no longer hand out the (spent) key.
    assert (await create(control, headers)).json()["detail"]["code"] == "LEASE_ALREADY_STARTED"
    assert (await _observe(control, headers, lease_id, "starting")).status_code == 409
    assert (await _observe(control, headers, lease_id, "ended")).status_code == 200


async def test_local_lease_for_install(deps: Deps, identities: Identities) -> None:
    user = await identities.user("carol")
    spec = {"name": "laptop", "launcher": "local", "gpu_count": 0, "walltime_seconds": 3600}
    async with deps.db.transaction() as tx:
        view, token = await leases_service.create_local_lease_for_install(
            deps, tx, owner_user_id=user["id"], actor_id="api_key:x", spec=spec, now=deps.clock()
        )
    assert view["state"] == "reserved"
    assert view["owner"]["id"] == user["id"]
    assert view["spec"]["launcher"] == "local"
    row = await leases_service.authenticate_lease(deps.db, token=token, now=deps.clock())
    assert row is not None and row["id"] == view["id"]
    worker = await deps.db.fetchone("SELECT kind, owner_user_id FROM workers WHERE id=?", (view["worker_id"],))
    assert worker == {"kind": "ephemeral", "owner_user_id": user["id"]}
    assert deps.headscale.preauth_keys == []  # type: ignore[attr-defined]


async def test_expiry_pass(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    user, headers = alice
    old = (await create(control, headers)).json()
    deps.clock.advance(3600)  # type: ignore[attr-defined]
    fresh = (await create(control, headers, request_id="req-2", token="t2")).json()
    done = (await create(control, headers, request_id="req-3", token="t3")).json()
    await _observe(control, headers, done["lease"]["id"], "cancelled")

    assert await leases_service.expire_leases(deps) == 0
    deps.clock.advance(86400 - 3600)  # type: ignore[attr-defined]
    assert await leases_service.expire_leases(deps) == 1
    expired = (await control.get(f"/api/v1/leases/{old['lease']['id']}", headers=headers)).json()
    assert (expired["state"], expired["reason"]) == ("ended", "expired")
    assert (await control.get(f"/api/v1/leases/{fresh['lease']['id']}", headers=headers)).json()["state"] == "reserved"
    worker = await deps.db.fetchone("SELECT stop_requested FROM workers WHERE id=?", (old["worker_id"],))
    assert worker is not None and worker["stop_requested"] == 1
    types = [e["type"] for e in await _events(deps, user["id"])]
    assert types == ["lease_ended", "lease_ended"]
    assert await leases_service.expire_leases(deps) == 0


async def test_pending_deadline_then_execution_deadline(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    """R10: a lease may wait max_pending_seconds in the scheduler (longer than walltime) and
    still get its full walltime from the moment it becomes ready."""
    _, headers = alice
    spec = {**SPEC, "walltime_seconds": 600, "max_pending_seconds": 7200}
    response = await control.post(
        "/api/v1/leases", json={"request_id": "slow", "token_hash": sha(TOKEN), "spec": spec}, headers=headers
    )
    grant = response.json()
    created = deps.clock()
    assert grant["lease"]["expires_at"] == created + 7200
    assert deps.headscale.preauth_keys[-1].expires_in_seconds == 7200  # type: ignore[attr-defined]
    deps.clock.advance(5000)  # type: ignore[attr-defined]  # queued far longer than walltime + slack
    assert await leases_service.expire_leases(deps) == 0
    async with deps.db.transaction() as tx:
        await leases_service.mark_lease_ready(
            tx, lease_id=grant["lease"]["id"], worker_id=grant["worker_id"], now=deps.clock()
        )
    ready = (await control.get(f"/api/v1/leases/{grant['lease']['id']}", headers=headers)).json()
    assert ready["expires_at"] == created + 5000 + 600 + 300
    deps.clock.advance(899)  # type: ignore[attr-defined]
    assert await leases_service.expire_leases(deps) == 0
    deps.clock.advance(1)  # type: ignore[attr-defined]
    assert await leases_service.expire_leases(deps) == 1


async def test_pending_deadline_expires_unstarted_lease(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    _, headers = alice
    spec = {**SPEC, "max_pending_seconds": 600}
    grant = (await control.post(
        "/api/v1/leases", json={"request_id": "r", "token_hash": sha(TOKEN), "spec": spec}, headers=headers
    )).json()
    deps.clock.advance(600)  # type: ignore[attr-defined]
    assert await leases_service.expire_leases(deps) == 1
    view = (await control.get(f"/api/v1/leases/{grant['lease']['id']}", headers=headers)).json()
    assert (view["state"], view["reason"]) == ("ended", "expired")


async def test_concurrent_duplicate_requests_mint_one_key(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    """R16: the request is claimed before minting, so a concurrent duplicate never mints."""
    _, headers = alice
    release = asyncio.Event()
    entered = asyncio.Event()
    original = deps.headscale.create_preauth_key

    async def slow_mint(**kwargs: Any) -> str:
        entered.set()
        await release.wait()
        return await original(**kwargs)

    deps.headscale.create_preauth_key = slow_mint  # type: ignore[method-assign]
    first = asyncio.create_task(create(control, headers))
    await entered.wait()
    duplicate = await create(control, headers)
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["code"] == "LEASE_REQUEST_IN_PROGRESS"
    release.set()
    created = await first
    assert created.status_code == 201, created.text
    assert len(deps.headscale.preauth_keys) == 1  # type: ignore[attr-defined]
    replay = await create(control, headers)
    assert replay.status_code == 200 and replay.json() == created.json()
    assert len(deps.headscale.preauth_keys) == 1  # type: ignore[attr-defined]


async def test_headscale_outage_reserves_nothing(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    """F0: Headscale failure → 502 HEADSCALE_UNAVAILABLE, no lease/worker/job left; retry works."""
    _, headers = alice
    original = deps.headscale.create_preauth_key

    async def down(**kwargs: Any) -> str:
        raise HeadscaleError("POST /api/v1/preauthkey: connection refused")

    deps.headscale.create_preauth_key = down  # type: ignore[method-assign]
    failed = await create(control, headers, initial_job={"name": "j", "command": "true", "gpu_count": 0})
    assert failed.status_code == 502
    assert failed.json()["detail"]["code"] == "HEADSCALE_UNAVAILABLE"
    for table in ("leases", "workers", "jobs"):
        assert (await deps.db.fetchone(f"SELECT COUNT(*) AS n FROM {table}"))["n"] == 0
    deps.headscale.create_preauth_key = original  # type: ignore[method-assign]
    retried = await create(control, headers, initial_job={"name": "j", "command": "true", "gpu_count": 0})
    assert retried.status_code == 201, retried.text


async def test_interrupted_claim_is_expired(
    control: httpx.AsyncClient, deps: Deps, alice: tuple[Row, dict[str, str]]
) -> None:
    """A claim whose minting never completed (server restart) does not linger as reserved."""
    _, headers = alice
    grant = (await create(control, headers)).json()
    await deps.db.execute("UPDATE leases SET authkey='' WHERE id=?", (grant["lease"]["id"],))
    assert (await create(control, headers)).json()["detail"]["code"] == "LEASE_REQUEST_IN_PROGRESS"
    assert await leases_service.expire_leases(deps) == 0
    deps.clock.advance(300)  # type: ignore[attr-defined]
    assert await leases_service.expire_leases(deps) == 1
    assert (await create(control, headers)).json()["detail"]["code"] == "LEASE_ALREADY_STARTED"
