"""Registration (CONTRACTS §5), offline sweep and worker visibility (§4.3)."""

from __future__ import annotations

import sqlite3
import uuid
from typing import Any

import httpx
import pytest

from conftest import Identities, bearer
from wh_server.auth.principal import Principal
from wh_server.deps import Deps
from wh_server.ports import TailnetIdentity
from wh_server.repos import groups as groups_repo
from wh_server.repos import workers as workers_repo
from wh_server.repos import storages as storages_repo
from wh_server.services import leases as leases_service
from wh_server.services import workers as workers_service
from wh_server.testing.fakes import FakeClock

PEER = "100.64.0.10"

def node(*tags: str, node_id: str = "node-1") -> TailnetIdentity:
    return TailnetIdentity(
        node_id=node_id, hostname="gpu1", dns_name="gpu1.wh.test.", addresses=[PEER], tags=list(tags)
    )

def report(worker_id: str | None = None, **overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "worker_id": worker_id or str(uuid.uuid4()),
        "name": "gpu1",
        "ssh_user": "wh",
        "harness_dir": "/var/lib/wh/harness",
        "machine_id_hash": "a" * 64,
        "boot_id": "boot-1",
        "daemon_version": "1",
        "gpus": [{
            "index": 0, "uuid": "GPU-0", "name": "A100", "memory_total_mb": 81920,
            "memory_used_mb": 100, "utilization_percent": 3.0, "busy": False,
            "workload_process_count": 0, "display_only": False, "activity_valid": True,
        }],
        "cpu": {"cores": 32, "load1": 0.5, "used_percent": 2.0},
        "ram": {"total_gb": 256.0, "used_gb": 10.0},
        "disk": {"total_gb": 1000.0, "used_gb": 100.0},
        "storages": [],
    }
    body.update(overrides)
    return body

async def test_shared_tag_registers_shared_worker(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared")
    body = report()
    response = await registration.post("/register", json=body)
    assert response.status_code == 200, response.text
    data = response.json()
    shared = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    assert data == {
        "worker_id": body["worker_id"], "kind": "shared", "group_id": shared["id"],
        "status": "online", "heartbeat_seconds": 30, "stop_requested": False, "update": None,
    }
    row = await workers_repo.get_worker(deps.db, body["worker_id"])
    assert row["owner_user_id"] is None
    assert row["tailnet_node_id"] == "node-1" and row["tailnet_dns_name"] == "gpu1.wh.test"
    record = await workers_service.get_worker_record(deps.db, body["worker_id"])
    assert record is not None and record.dns_name == "gpu1.wh.test" and record.ssh_user == "wh"

async def test_personal_tag_registers_personal_worker(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    alice = await identities.user("alice")
    deps.tailnet.identities[PEER] = node("tag:wh-personal-alice")
    response = await registration.post("/register", json=report())
    assert response.status_code == 200, response.text
    personal = await groups_repo.get_personal_group(deps.db, alice["id"])
    assert response.json()["kind"] == "personal"
    assert response.json()["group_id"] == personal["id"]
    row = await workers_repo.get_worker(deps.db, response.json()["worker_id"])
    assert row["owner_user_id"] == alice["id"]

async def _local_lease(deps: Deps, owner: dict[str, Any]) -> tuple[dict[str, Any], str]:
    async with deps.db.transaction() as tx:
        return await leases_service.create_local_lease_for_install(
            deps, tx, owner_user_id=owner["id"], actor_id="test",
            spec={"name": "eph", "launcher": "local", "gpu_count": 0, "walltime_seconds": 3600},
            now=deps.clock(),
        )

async def test_ephemeral_tag_needs_valid_lease_token(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    alice = await identities.user("alice")
    lease, token = await _local_lease(deps, alice)
    deps.tailnet.identities[PEER] = node("tag:wh-ephemeral")
    body = report(lease["worker_id"], name="ignored")

    missing = await registration.post("/register", json=body)
    assert missing.status_code == 401
    invalid = await registration.post("/register", json=body, headers=bearer("nope"))
    assert invalid.status_code == 401
    other_id = await registration.post("/register", json=report(), headers=bearer(token))
    assert other_id.status_code == 409
    assert other_id.json()["detail"]["code"] == "IDENTITY_CONFLICT"

    response = await registration.post("/register", json=body, headers=bearer(token))
    assert response.status_code == 200, response.text
    personal = await groups_repo.get_personal_group(deps.db, alice["id"])
    assert response.json()["kind"] == "ephemeral"
    assert response.json()["group_id"] == personal["id"]
    row = await workers_repo.get_worker(deps.db, lease["worker_id"])
    assert row["name"] == "eph" and row["status"] == "online"
    view = await leases_service.lease_view_for_worker(deps.db, lease["worker_id"])
    assert view["state"] == "ready" and view["ready_at"] == deps.clock()

async def test_finished_lease_tells_its_worker_to_stop(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities, clock: FakeClock
) -> None:
    alice = await identities.user("alice")
    lease, token = await _local_lease(deps, alice)
    deps.tailnet.identities[PEER] = node("tag:wh-ephemeral")
    body = report(lease["worker_id"])
    first = await registration.post("/register", json=body, headers=bearer(token))
    assert first.status_code == 200 and first.json()["stop_requested"] is False
    async with deps.db.transaction() as tx:
        await leases_service.finish_lease_in_tx(
            tx, await leases_service.find_lease_by_token(tx, token=token), state="ended",
            scheduler_job_id=None, reason=None, observed_at=None, now=clock(),
        )
    last_heartbeat = (await workers_repo.get_worker(deps.db, lease["worker_id"]))["last_heartbeat"]

    clock.advance(30)
    response = await registration.post("/register", json=body, headers=bearer(token))
    assert response.status_code == 200, response.text
    assert response.json()["stop_requested"] is True
    # Not a re-registration: no heartbeat recorded, the lease stays ended.
    assert (await workers_repo.get_worker(deps.db, lease["worker_id"]))["last_heartbeat"] == last_heartbeat
    assert (await leases_service.lease_view_for_worker(deps.db, lease["worker_id"]))["state"] == "ended"
    # Only the lease's own worker learns that; a foreign worker id still conflicts.
    other = await registration.post("/register", json=report(), headers=bearer(token))
    assert other.status_code == 409
    # Expired leases end the same way.
    lease2, token2 = await _local_lease(deps, alice)
    clock.advance(86400)  # past the default max_pending_seconds admission deadline
    expired = await registration.post("/register", json=report(lease2["worker_id"]), headers=bearer(token2))
    assert expired.status_code == 200 and expired.json()["stop_requested"] is True

async def test_unknown_node_and_untagged_node_get_403(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    response = await registration.post("/register", json=report())
    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "UNKNOWN_NODE"
    deps.tailnet.identities[PEER] = node("tag:wh-worker-nonexistent", "tag:other")
    response = await registration.post("/register", json=report())
    assert response.status_code == 403
    assert response.json()["detail"]["code"] == "UNKNOWN_NODE"

async def test_worker_id_bound_to_other_node_conflicts(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    body = report()
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared", node_id="node-1")
    assert (await registration.post("/register", json=body)).status_code == 200
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared", node_id="node-2")
    response = await registration.post("/register", json=body)
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "IDENTITY_CONFLICT"

async def test_missing_required_storage_degrades_and_unknown_markers_are_reasons(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    session = await identities.web_session(admin)
    control = identities.control
    created = await control.post(
        "/api/v1/admin/storages", json={"name": "data"}, headers=session.headers
    )
    storage_id = created.json()["id"]
    shared = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    put = await control.put(
        f"/api/v1/admin/groups/{shared['id']}/storages",
        json={"storage_ids": [storage_id]},
        headers=session.headers,
    )
    assert put.status_code == 200, put.text
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared")
    stray = str(uuid.uuid4())
    body = report(storages=[{"storage_id": stray, "path": "/data/x"}])
    response = await registration.post("/register", json=body)
    assert response.status_code == 200
    assert response.json()["status"] == "degraded"
    view = (await control.get(f"/api/v1/workers/{body['worker_id']}", headers=session.headers)).json()
    assert view["status"] == "degraded"
    assert [s["id"] for s in view["missing_storages"]] == [storage_id]
    assert any(stray in reason for reason in view["health_reasons"])
    assert any("data" in reason for reason in view["health_reasons"])

    body["storages"] = [{"storage_id": storage_id, "path": "/data/data"}]
    assert (await registration.post("/register", json=body)).json()["status"] == "online"
    view = (await control.get(f"/api/v1/workers/{body['worker_id']}", headers=session.headers)).json()
    assert view["missing_storages"] == [] and view["health_reasons"] == []
    assert view["storages"] == [{
        "storage_id": storage_id, "name": "data", "path": "/data/data", "write_verified_at": None,
        "path_ok": True, "path_error": None,
    }]

async def _storage(control: httpx.AsyncClient, session: Any, name: str) -> str:
    created = await control.post("/api/v1/admin/storages", json={"name": name}, headers=session.headers)
    assert created.status_code == 201, created.text
    assert created.json()["container_path"] == f"/data/{name}"
    return created.json()["id"]

async def test_required_storage_at_wrong_path_degrades_worker(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    session = await identities.web_session(admin)
    control = identities.control
    storage_id = await _storage(control, session, "ibex_c2324")
    shared = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    put = await control.put(
        f"/api/v1/admin/groups/{shared['id']}/storages", json={"storage_ids": [storage_id]}, headers=session.headers
    )
    assert put.status_code == 200, put.text
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared")
    body = report(storages=[{"storage_id": storage_id, "path": "/data/ibex-c2324"}])
    assert (await registration.post("/register", json=body)).json()["status"] == "degraded"
    view = (await control.get(f"/api/v1/workers/{body['worker_id']}", headers=session.headers)).json()
    reason = "storage ibex_c2324 at /data/ibex-c2324, expected /data/ibex_c2324"
    assert view["status"] == "degraded" and view["health_reasons"] == [reason]
    # Seen at the wrong path still counts as observed.
    assert view["missing_storages"] == []
    assert [(s["storage_id"], s["path_ok"], s["path_error"]) for s in view["storages"]] == [(storage_id, False, reason)]

    body["storages"] = [{"storage_id": storage_id, "path": "/data/ibex_c2324/"}]
    assert (await registration.post("/register", json=body)).json()["status"] == "online"
    view = (await control.get(f"/api/v1/workers/{body['worker_id']}", headers=session.headers)).json()
    assert view["health_reasons"] == [] and view["storages"][0]["path_ok"] is True

async def test_optional_storage_at_wrong_path_is_storage_scoped(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    session = await identities.web_session(admin)
    control = identities.control
    storage_id = await _storage(control, session, "ibex_c2324")
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared")
    body = report(storages=[{"storage_id": storage_id, "path": "/data/ibex-c2324"}])
    assert (await registration.post("/register", json=body)).json()["status"] == "online"
    view = (await control.get(f"/api/v1/workers/{body['worker_id']}", headers=session.headers)).json()
    assert view["status"] == "online" and view["health_reasons"] == []
    assert [(s["storage_id"], s["path"], s["path_ok"], s["path_error"]) for s in view["storages"]] == [(
        storage_id, "/data/ibex-c2324", False, "storage ibex_c2324 at /data/ibex-c2324, expected /data/ibex_c2324",
    )]

@pytest.mark.parametrize("name", ["Data", "_data", "-data", "da.ta", "da ta", "", "a" * 65])
async def test_storage_names_must_be_container_safe(identities: Identities, name: str) -> None:
    admin = await identities.admin()
    session = await identities.web_session(admin)
    response = await identities.control.post("/api/v1/admin/storages", json={"name": name}, headers=session.headers)
    assert response.status_code == 422, response.text

async def test_storage_name_rule_leaves_existing_rows_alone(deps: Deps, identities: Identities) -> None:
    admin = await identities.admin()
    session = await identities.web_session(admin)
    async with deps.db.transaction() as tx:
        await storages_repo.insert_storage(tx, storage_id="legacy", name="Legacy.Share", description="", now=0.0)
    listed = (await identities.control.get("/api/v1/admin/storages", headers=session.headers)).json()
    assert [(s["name"], s["container_path"]) for s in listed] == [("Legacy.Share", "/data/Legacy.Share")]
    assert (await _storage(identities.control, session, "a" * 64))

async def test_null_gpu_telemetry_is_accepted(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared")
    gpu = {
        "index": 0, "uuid": "GPU-0", "name": "A100", "memory_total_mb": 81920,
        "memory_used_mb": None, "utilization_percent": None, "busy": None,
        "workload_process_count": None, "display_only": False, "activity_valid": False,
    }
    body = report(gpus=[gpu])
    assert (await registration.post("/register", json=body)).status_code == 200
    _, token = await identities.api_key(admin)
    view = (await identities.control.get(f"/api/v1/workers/{body['worker_id']}", headers=bearer(token))).json()
    assert view["gpus"][0]["utilization_percent"] is None
    assert view["gpus"][0]["busy"] is None
    assert view["gpus"][0]["allocated_job_id"] is None

ENVIRONMENT = {
    "local_volumes": [{"name": "nvme", "path": "/local/nvme", "total_gb": 1800.0, "free_gb": 1200.5}],
    "cache_path": "/data/datawaha/.wh-cache/gpu1",
    "home_mounts": ["Work", "Data"],
    "overlay": {"kind": "image", "size_mb": 20480, "free_mb": 19000},
}

async def test_environment_fields_are_shown_and_optional(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared")
    _, token = await identities.api_key(admin)
    old = report()
    assert (await registration.post("/register", json=old)).status_code == 200
    view = (await identities.control.get(f"/api/v1/workers/{old['worker_id']}", headers=bearer(token))).json()
    assert (view["local_volumes"], view["cache_path"], view["home_mounts"], view["overlay"]) == (None, None, None, None)

    body = report(old["worker_id"], **{**ENVIRONMENT, "overlay": {"kind": "tmpfs", "size_mb": None, "free_mb": None}})
    assert (await registration.post("/register", json=body)).status_code == 200
    view = (await identities.control.get(f"/api/v1/workers/{body['worker_id']}", headers=bearer(token))).json()
    assert view["local_volumes"] == ENVIRONMENT["local_volumes"]
    assert view["cache_path"] == "/data/datawaha/.wh-cache/gpu1"
    assert view["overlay"] == {"kind": "tmpfs", "size_mb": None, "free_mb": None}
    assert view["home_mounts"] is None  # shared worker: never exposed

    # A daemon that stops reporting (downgrade) clears the stale environment.
    assert (await registration.post("/register", json=old)).status_code == 200
    view = (await identities.control.get(f"/api/v1/workers/{old['worker_id']}", headers=bearer(token))).json()
    assert view["local_volumes"] is None and view["overlay"] is None

    bad = report(overlay={"kind": "squashfs"})
    assert (await registration.post("/register", json=bad)).status_code == 422

async def test_home_mounts_only_shown_to_personal_owner(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    alice = await identities.user("alice")
    deps.tailnet.identities[PEER] = node("tag:wh-personal-alice")
    body = report(**ENVIRONMENT)
    assert (await registration.post("/register", json=body)).status_code == 200
    _, alice_token = await identities.api_key(alice)
    _, admin_token = await identities.api_key(admin)
    owner = (await identities.control.get(f"/api/v1/workers/{body['worker_id']}", headers=bearer(alice_token))).json()
    assert owner["home_mounts"] == ["Work", "Data"]
    assert owner["overlay"] == ENVIRONMENT["overlay"] and owner["cache_path"] == ENVIRONMENT["cache_path"]
    other = (await identities.control.get(f"/api/v1/workers/{body['worker_id']}", headers=bearer(admin_token))).json()
    assert other["home_mounts"] is None
    assert other["local_volumes"] == ENVIRONMENT["local_volumes"]

async def test_offline_sweep_after_120_seconds(
    deps: Deps, clock: FakeClock, registration: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared")
    body = report()
    await registration.post("/register", json=body)
    clock.advance(119)
    await workers_service.mark_stale_workers_offline(deps.db, now=clock())
    assert (await workers_repo.get_worker(deps.db, body["worker_id"]))["status"] == "online"
    clock.advance(2)
    assert await workers_service.mark_stale_workers_offline(deps.db, now=clock()) == 1
    assert (await workers_repo.get_worker(deps.db, body["worker_id"]))["status"] == "offline"
    await registration.post("/register", json=body)
    assert (await workers_repo.get_worker(deps.db, body["worker_id"]))["status"] == "online"

async def test_visibility_and_machine_id_exposure(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    deps.tailnet.identities[PEER] = node("tag:wh-personal-alice")
    personal = report(name="alice-laptop")
    assert (await registration.post("/register", json=personal)).status_code == 200
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared", node_id="node-2")
    shared = report(name="gpu1")
    assert (await registration.post("/register", json=shared)).status_code == 200

    control = identities.control
    _, alice_token = await identities.api_key(alice)
    _, bob_token = await identities.api_key(bob)
    _, admin_token = await identities.api_key(admin)

    alice_list = (await control.get("/api/v1/workers", headers=bearer(alice_token))).json()
    assert [w["id"] for w in alice_list] == [personal["worker_id"]]
    assert alice_list[0]["machine_id_hash"] == "a" * 64
    assert alice_list[0]["group"]["kind"] == "personal"

    assert (await control.get("/api/v1/workers", headers=bearer(bob_token))).json() == []
    hidden = await control.get(f"/api/v1/workers/{personal['worker_id']}", headers=bearer(bob_token))
    assert hidden.status_code == 404
    hidden = await control.get(f"/api/v1/workers/{shared['worker_id']}", headers=bearer(bob_token))
    assert hidden.status_code == 404

    admin_list = (await control.get("/api/v1/workers", headers=bearer(admin_token))).json()
    assert {w["id"] for w in admin_list} == {personal["worker_id"], shared["worker_id"]}
    assert all(w["machine_id_hash"] is None for w in admin_list)

    alice_principal = await _principal(deps, alice)
    bob_principal = await _principal(deps, bob)
    assert await workers_service.visible_worker(deps.db, alice_principal, personal["worker_id"]) is not None
    assert await workers_service.visible_worker(deps.db, bob_principal, personal["worker_id"]) is None
    assert await workers_service.can_reorder(deps.db, alice_principal, personal["worker_id"])
    assert not await workers_service.can_reorder(deps.db, alice_principal, shared["worker_id"])
    assert await workers_service.worker_owner_user_id(deps.db, personal["worker_id"]) == alice["id"]

async def _principal(deps: Deps, user: dict[str, Any]) -> Principal:
    return Principal(
        user_id=user["id"], username=user["username"], display_name=user["display_name"],
        is_admin=user["is_admin"], credential_kind="api_key", actor_id="api_key:test",
    )


async def test_node_rebinding_under_new_worker_id_supersedes_idle_row(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    """R6: a node that lost its worker id keeps one schedulable worker row."""
    await identities.admin()
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared", node_id="node-1")
    old = report()
    assert (await registration.post("/register", json=old)).status_code == 200
    new = report()
    response = await registration.post("/register", json=new)
    assert response.status_code == 200, response.text
    old_row = await workers_repo.get_worker(deps.db, old["worker_id"])
    new_row = await workers_repo.get_worker(deps.db, new["worker_id"])
    assert old_row["tailnet_node_id"] is None and old_row["status"] == "offline"
    assert old_row["health_reasons"] == [f"superseded by worker {new['worker_id']}"]
    assert new_row["tailnet_node_id"] == "node-1" and new_row["status"] == "online"
    bound = await deps.db.fetchall("SELECT id FROM workers WHERE tailnet_node_id='node-1'")
    assert [row["id"] for row in bound] == [new["worker_id"]]
    # Rebinding back works the same way: the node is never bound to two rows at once.
    back = await registration.post("/register", json=old)
    assert back.status_code == 200
    assert (await workers_repo.get_worker(deps.db, new["worker_id"]))["tailnet_node_id"] is None


async def test_node_rebinding_with_active_job_or_other_owner_conflicts(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    alice = await identities.user("alice")
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared", node_id="node-1")
    old = report()
    assert (await registration.post("/register", json=old)).status_code == 200
    await deps.db.execute(
        """INSERT INTO jobs (id, owner_user_id, actor_id, worker_id, worker_name, name, command,
               gpu_count, gpu_indices, state, priority, created_at)
           VALUES ('j1', ?, 'test', ?, 'gpu1', 'j', 'true', 0, '[]', 'running', 'normal', 1)""",
        (alice["id"], old["worker_id"]),
    )
    busy = await registration.post("/register", json=report())
    assert busy.status_code == 409 and busy.json()["detail"]["code"] == "IDENTITY_CONFLICT"
    await deps.db.execute("UPDATE jobs SET state='finished' WHERE id='j1'")
    deps.tailnet.identities[PEER] = node("tag:wh-personal-alice", node_id="node-1")
    retagged = await registration.post("/register", json=report())
    assert retagged.status_code == 409 and retagged.json()["detail"]["code"] == "IDENTITY_CONFLICT"
    assert (await workers_repo.get_worker(deps.db, old["worker_id"]))["tailnet_node_id"] == "node-1"


async def test_node_rebinding_ends_active_jobs_of_the_offline_row(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    alice = await identities.user("alice")
    deps.tailnet.identities[PEER] = node("tag:wh-worker-shared", node_id="node-1")
    old, new = report(), report()
    assert (await registration.post("/register", json=old)).status_code == 200
    for job_id, state in (("j1", "running"), ("j2", "stopping")):
        await deps.db.execute(
            """INSERT INTO jobs (id, owner_user_id, actor_id, worker_id, worker_name, name, command,
                   gpu_count, gpu_indices, state, priority, created_at)
               VALUES (?, ?, 'test', ?, 'gpu1', 'j', 'true', 0, '[]', ?, 'normal', 1)""",
            (job_id, alice["id"], old["worker_id"], state),
        )
    assert (await registration.post("/register", json=new)).status_code == 409
    await deps.db.execute("UPDATE workers SET status='offline' WHERE id=?", (old["worker_id"],))
    response = await registration.post("/register", json=new)
    assert response.status_code == 200, response.text
    jobs = await deps.db.fetchall("SELECT state, failure_reason FROM jobs ORDER BY id")
    reason = "the worker returned under a new worker id"
    assert [(job["state"], job["failure_reason"]) for job in jobs] == [("failed", reason), ("stopped", reason)]
    events = await deps.db.fetchall("SELECT type FROM events WHERE user_id=? ORDER BY sequence", (alice["id"],))
    assert [event["type"] for event in events] == ["job_failed", "job_stopped"]
    assert (await workers_repo.get_worker(deps.db, old["worker_id"]))["tailnet_node_id"] is None
    assert (await workers_repo.get_worker(deps.db, new["worker_id"]))["tailnet_node_id"] == "node-1"


async def test_schema_rejects_two_rows_on_one_node(deps: Deps, identities: Identities) -> None:
    await identities.admin()
    shared = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    for worker_id in ("w1", "w2"):
        await deps.db.execute(
            "INSERT INTO workers (id, name, kind, group_id, created_at) VALUES (?, ?, 'shared', ?, 1)",
            (worker_id, worker_id, shared["id"]),
        )
    await deps.db.execute("UPDATE workers SET tailnet_node_id='n' WHERE id='w1'")
    with pytest.raises(sqlite3.IntegrityError):
        await deps.db.execute("UPDATE workers SET tailnet_node_id='n' WHERE id='w2'")
    await deps.db.execute("UPDATE workers SET tailnet_node_id=NULL WHERE id='w1'")  # NULLs never collide


async def test_lease_startup_error_fails_lease_instead_of_ready(
    deps: Deps, registration: httpx.AsyncClient, identities: Identities
) -> None:
    alice = await identities.user("alice")
    lease, token = await _local_lease(deps, alice)
    deps.tailnet.identities[PEER] = node("tag:wh-ephemeral")
    body = report(lease["worker_id"], startup_error="lease requires 1 GPU, 0 visible")
    response = await registration.post("/register", json=body, headers=bearer(token))
    assert response.status_code == 200, response.text
    assert response.json()["stop_requested"] is True
    view = await leases_service.lease_view_for_worker(deps.db, lease["worker_id"])
    assert view["state"] == "failed" and view["ready_at"] is None
    assert view["reason"] == "worker startup failed: lease requires 1 GPU, 0 visible"
    events = await deps.db.fetchall("SELECT type FROM events WHERE user_id=?", (alice["id"],))
    assert [e["type"] for e in events] == ["lease_failed"]


async def test_worker_view_hostname_and_null_telemetry_before_heartbeat(
    deps: Deps, identities: Identities
) -> None:
    """R11/R8: a reserved lease worker has a generated hostname and null cpu/ram."""
    alice = await identities.user("alice")
    lease, _ = await _local_lease(deps, alice)
    _, token = await identities.api_key(alice)
    view = (await identities.control.get(f"/api/v1/workers/{lease['worker_id']}", headers=bearer(token))).json()
    assert view["name"] == "eph"
    assert view["hostname"] == "wh-ephemeral-" + lease["worker_id"].replace("-", "")[:8]
    assert view["cpu"] is None and view["ram"] is None
