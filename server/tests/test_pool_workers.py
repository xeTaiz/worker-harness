"""Pool workers, preemptible jobs, named-group visibility, pairing, watcher preemption, OOM, and v5->v6 migration."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

import aiosqlite
import httpx
import pytest

from conftest import Identities, bearer, launched
from wh_server.database import Database
from wh_server.migrations import LATEST_VERSION, STEPS, apply_migrations
from wh_server.ports import TailnetIdentity
from wh_server.repos import events as events_repo
from wh_server.repos import groups as groups_repo
from wh_server.repos import jobs as jobs_repo
from wh_server.repos import storages as storages_repo
from wh_server.repos import workers as workers_repo
from wh_server.services import dispatch, reconcile, runner_staging
from wh_server.deps import Deps

HARNESS = "/var/lib/wh/harness"
RUNNER_SOURCE = b"#!/usr/bin/env python3\nprint('fake runner')\n"
PEER_PERSONAL = "100.64.0.10"
PEER_POOL = "100.64.0.11"


@pytest.fixture(autouse=True)
def runner_asset(deps: Deps) -> None:
    path = deps.config.assets_dir / "runner" / "wh_runner.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(RUNNER_SOURCE)


def gpu(index: int, *, uuid_str: str | None = None, busy: bool = False) -> dict[str, Any]:
    return {
        "index": index,
        "uuid": uuid_str or f"GPU-phys-{index}",
        "name": "RTX 4090",
        "memory_total_mb": 24576,
        "memory_used_mb": 100,
        "utilization_percent": 0.0,
        "busy": busy,
        "workload_process_count": 0,
        "display_only": False,
        "activity_valid": True,
    }


def script_runner(deps: Deps, command: str, view: dict[str, Any], job_id: str | None = None) -> None:
    runner = runner_staging.load_runner(deps)
    prefix = f"python3 {HARNESS}/bin/{runner.filename} {command}"
    if job_id:
        prefix = f"{prefix} {HARNESS}/jobs/{job_id}"
    deps.transport.script(prefix, stdout=json.dumps(view))  # type: ignore[attr-defined]


async def register_worker(
    deps: Deps,
    *,
    peer_ip: str,
    tags: list[str],
    worker_id: str,
    name: str,
    machine_id_hash: str = "mach-hash-1",
    gpus: list[dict[str, Any]] | None = None,
    storages: list[dict[str, str]] | None = None,
    pool_host: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from wh_server.services import registration as reg_service

    deps.tailnet.identities[peer_ip] = TailnetIdentity(  # type: ignore[attr-defined]
        node_id=f"node-{worker_id[:8]}",
        hostname=name,
        dns_name=f"{name}.wh.test",
        addresses=[peer_ip],
        tags=tags,
    )
    payload: dict[str, Any] = {
        "worker_id": worker_id,
        "name": name,
        "ssh_user": "root",
        "harness_dir": HARNESS,
        "machine_id_hash": machine_id_hash,
        "gpus": gpus if gpus is not None else [gpu(0)],
        "storages": storages or [],
    }
    if pool_host is not None:
        payload["pool_host"] = pool_host
    resp = await reg_service.register(
        deps,
        peer_ip=peer_ip,
        report=reg_service.WorkerReport.model_validate(payload),
        lease_token=None,
    )
    return resp.model_dump()


async def test_migration_v5_to_v6_on_populated_db_preserves_fks(tmp_path: Path) -> None:
    db_path = tmp_path / "upgrade.sqlite"
    async with aiosqlite.connect(db_path) as conn:
        await conn.execute("PRAGMA foreign_keys = ON")
        for step in STEPS[:5]:
            await conn.execute("BEGIN IMMEDIATE")
            for stmt in __import__("wh_server.migrations", fromlist=["split_statements"]).split_statements(step.SQL):
                await conn.execute(stmt)
            await conn.execute(f"PRAGMA user_version = {step.VERSION}")
            await conn.execute("COMMIT")
        # Populate users, worker_groups, workers, jobs, events, install_tokens, setup_tokens.
        await conn.execute(
            "INSERT INTO users (id, username, display_name, is_admin, disabled, created_at, updated_at) "
            "VALUES ('u1', 'alice', 'Alice', 0, 0, 1.0, 1.0)"
        )
        await conn.execute(
            "INSERT INTO worker_groups (id, name, kind, owner_user_id, tailnet_tag, created_at) "
            "VALUES ('g1', 'personal-alice', 'personal', 'u1', 'tag:wh-personal-alice', 1.0)"
        )
        await conn.execute(
            "INSERT INTO workers (id, name, kind, group_id, owner_user_id, created_at) "
            "VALUES ('w1', 'box', 'personal', 'g1', 'u1', 1.0)"
        )
        await conn.execute(
            "INSERT INTO jobs (id, owner_user_id, actor_id, worker_id, worker_name, name, command, state, created_at) "
            "VALUES ('j1', 'u1', 'api_key:k1', 'w1', 'box', 'train', 'echo hi', 'finished', 1.0), "
            "('j2', 'u1', 'api_key:k1', 'w1', 'box', 'train', 'echo hi', 'lost', 1.0)"
        )
        await conn.execute(
            "INSERT INTO events (user_id, type, worker_id, job_id, details, created_at) "
            "VALUES ('u1', 'job_finished', 'w1', 'j1', '{}', 1.0)"
        )
        await conn.execute(
            "INSERT INTO install_tokens (id, token_hash, kind, group_id, created_by, created_at, expires_at) "
            "VALUES ('t1', 'hash1', 'persistent', 'g1', 'u1', 1.0, 100.0)"
        )
        await conn.execute(
            "INSERT INTO setup_tokens (id, token_hash, user_id, worker, created_at, expires_at) "
            "VALUES ('s1', 'shash1', 'u1', 'persistent', 1.0, 100.0)"
        )
        await conn.commit()

        version = await apply_migrations(conn)
        assert version == LATEST_VERSION
        async with conn.execute("PRAGMA foreign_keys") as cur:
            assert (await cur.fetchone())[0] == 1
        async with conn.execute("PRAGMA foreign_key_check") as cur:
            assert await cur.fetchall() == []
        async with conn.execute("SELECT id, state, failure_reason FROM jobs ORDER BY id") as cur:
            assert [tuple(row) for row in await cur.fetchall()] == [
                ("j1", "finished", None),
                ("j2", "failed", "the server lost track of this job"),
            ]
        # Verify new CHECK constraints accept 'pool' and 'job_preempting'.
        await conn.execute(
            "INSERT INTO workers (id, name, kind, group_id, owner_user_id, created_at) "
            "VALUES ('w2', 'box-pool', 'pool', 'g1', 'u1', 2.0)"
        )
        await conn.execute(
            "INSERT INTO events (user_id, type, worker_id, job_id, details, created_at) "
            "VALUES ('u1', 'job_preempting', 'w2', 'j1', '{}', 2.0)"
        )
        await conn.commit()


async def test_pool_visibility_named_groups_only_and_toggle(
    deps: Deps, control: httpx.AsyncClient, identities: Identities
) -> None:
    admin = await identities.admin()
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    carol = await identities.user("carol")
    shared = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    assert shared is not None
    named_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await groups_repo.insert_group(
            tx, group_id=named_id, name="lab", kind="named",
            tailnet_tag="tag:wh-worker-lab", owner_user_id=None, now=deps.clock(),
        )
        # alice and bob share named group "lab"; alice and carol only share "shared".
        await groups_repo.add_member(tx, named_id, alice["id"])
        await groups_repo.add_member(tx, named_id, bob["id"])
        await groups_repo.add_member(tx, shared["id"], alice["id"])
        await groups_repo.add_member(tx, shared["id"], carol["id"])

    pool_id = str(uuid.uuid4())
    await register_worker(
        deps,
        peer_ip=PEER_POOL,
        tags=["tag:wh-pool-alice"],
        worker_id=pool_id,
        name="alice-pool",
        pool_host={"owner_active": False, "memory_limit_mb": 32768, "oom_kill_count": 0, "pool_gpu_uuids": []},
    )

    _, alice_tok = await identities.api_key(alice)
    _, bob_tok = await identities.api_key(bob)
    _, carol_tok = await identities.api_key(carol)
    _, admin_tok = await identities.api_key(admin)

    # Owner sees pool worker with machine_id_hash and pool fields.
    alice_workers = (await control.get("/api/v1/workers", headers=bearer(alice_tok))).json()
    alice_pool = next(w for w in alice_workers if w["id"] == pool_id)
    assert alice_pool["kind"] == "pool"
    assert alice_pool["pool_enabled"] is True
    assert alice_pool["memory_limit_mb"] == 32768
    assert alice_pool["machine_id_hash"] == "mach-hash-1"

    # Bob (same named group) sees pool worker without owner's machine_id_hash.
    bob_workers = (await control.get("/api/v1/workers", headers=bearer(bob_tok))).json()
    bob_pool = next(w for w in bob_workers if w["id"] == pool_id)
    assert bob_pool["machine_id_hash"] is None

    # Carol (only shares 'shared' group) cannot see alice's pool worker.
    carol_workers = (await control.get("/api/v1/workers", headers=bearer(carol_tok))).json()
    assert all(w["id"] != pool_id for w in carol_workers)
    assert (await control.get(f"/api/v1/workers/{pool_id}", headers=bearer(carol_tok))).status_code == 404

    # Bob cannot toggle alice's pool (403); alice and admin can.
    assert (await control.patch(f"/api/v1/workers/{pool_id}/pool", json={"enabled": False}, headers=bearer(bob_tok))).status_code == 403
    off = await control.patch(f"/api/v1/workers/{pool_id}/pool", json={"enabled": False}, headers=bearer(alice_tok))
    assert off.status_code == 200 and off.json()["pool_enabled"] is False
    on = await control.patch(f"/api/v1/workers/{pool_id}/pool", json={"enabled": True}, headers=bearer(admin_tok))
    assert on.status_code == 200 and on.json()["pool_enabled"] is True


async def test_pool_submit_validation_tunnels_notebooks_and_sandbox_spec(
    deps: Deps, control: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    storage_id = str(uuid.uuid4())
    named_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await storages_repo.insert_storage(tx, storage_id=storage_id, name="datasets", description="", now=deps.clock())
        await groups_repo.insert_group(
            tx, group_id=named_id, name="lab", kind="named",
            tailnet_tag="tag:wh-worker-lab", owner_user_id=None, now=deps.clock(),
        )
        await groups_repo.add_member(tx, named_id, alice["id"])
        await groups_repo.add_member(tx, named_id, bob["id"])

    pool_id = str(uuid.uuid4())
    await register_worker(
        deps,
        peer_ip=PEER_POOL,
        tags=["tag:wh-pool-alice"],
        worker_id=pool_id,
        name="alice-pool",
        storages=[{"storage_id": storage_id, "path": "/data/datasets"}],
        pool_host={"owner_active": False, "memory_limit_mb": 16384, "oom_kill_count": 0, "pool_gpu_uuids": []},
    )
    _, bob_tok = await identities.api_key(bob)

    # Tunnels and notebooks are refused on pool workers.
    tun = await control.post("/api/v1/tunnels", json={"worker_id": pool_id, "remote_port": 8080, "name": "t"}, headers=bearer(bob_tok))
    assert tun.status_code == 409 and tun.json()["detail"]["code"] == "POOL_UNSUPPORTED"
    nb = await control.post("/api/v1/notebooks", json={"worker_id": pool_id, "cwd": "/data/datasets"}, headers=bearer(bob_tok))
    assert nb.status_code == 409 and nb.json()["detail"]["code"] == "POOL_UNSUPPORTED"

    # Missing storages rejected (422).
    no_st = await control.post("/api/v1/jobs", json={"worker_id": pool_id, "name": "j", "command": "echo hi", "gpu_count": 1}, headers=bearer(bob_tok))
    assert no_st.status_code == 422 and no_st.json()["detail"]["code"] == "MISSING_STORAGE"

    # Unknown storage name rejected (422).
    bad_st = await control.post("/api/v1/jobs", json={"worker_id": pool_id, "name": "j", "command": "echo hi", "gpu_count": 1, "storages": ["other"]}, headers=bearer(bob_tok))
    assert bad_st.status_code == 422 and bad_st.json()["detail"]["code"] == "MISSING_STORAGE"

    # Valid submission succeeds with preemptible=True, WH_PREEMPTIBLE=1, and sandbox.json written.
    script_runner(deps, "launch", {"state": "running", "runtime": {"pid": 50, "pgid": 51, "boot_id": "b", "runner_version": "1"}})
    ok = await control.post(
        "/api/v1/jobs",
        json={"worker_id": pool_id, "name": "train", "command": "python train.py", "gpu_count": 1, "storages": ["datasets"]},
        headers=bearer(bob_tok),
    )
    assert ok.status_code == 201, ok.text
    job = ok.json()
    assert job["preemptible"] is True
    assert job["storages"] == ["datasets"]

    # Check staged files contain sandbox.json and WH_PREEMPTIBLE in env.json.
    calls = deps.transport.calls  # type: ignore[attr-defined]
    write_call = next(call for call in calls if call.stdin and call.stdin.startswith(b"{"))
    staged = json.loads(write_call.stdin.decode())
    assert "sandbox.json" in staged
    env_payload = json.loads(staged["env.json"]["content"])
    assert env_payload["WH_PREEMPTIBLE"] == "1"
    assert env_payload["WH_PREEMPT_GRACE"] == "60"
    sandbox_payload = json.loads(staged["sandbox.json"]["content"])
    assert sandbox_payload["network"] is False
    assert sandbox_payload["storages"] == ["/data/datasets"]
    assert sandbox_payload["oom_score_adj"] == 1000


async def test_owner_job_and_watcher_preempt_pool_job_with_60s_grace_and_event(
    deps: Deps, control: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    storage_id = str(uuid.uuid4())
    named_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await storages_repo.insert_storage(tx, storage_id=storage_id, name="datasets", description="", now=deps.clock())
        await groups_repo.insert_group(
            tx, group_id=named_id, name="lab", kind="named",
            tailnet_tag="tag:wh-worker-lab", owner_user_id=None, now=deps.clock(),
        )
        await groups_repo.add_member(tx, named_id, alice["id"])
        await groups_repo.add_member(tx, named_id, bob["id"])

    personal_id = str(uuid.uuid4())
    pool_id = str(uuid.uuid4())
    await register_worker(
        deps, peer_ip=PEER_PERSONAL, tags=["tag:wh-personal-alice"],
        worker_id=personal_id, name="alice-box", gpus=[gpu(0, uuid_str="GPU-A", busy=True)],
    )
    await register_worker(
        deps, peer_ip=PEER_POOL, tags=["tag:wh-pool-alice"],
        worker_id=pool_id, name="alice-pool", gpus=[gpu(0, uuid_str="GPU-A", busy=False)],
        storages=[{"storage_id": storage_id, "path": "/data/datasets"}],
        pool_host={"owner_active": False, "memory_limit_mb": 32768, "oom_kill_count": 0, "pool_gpu_uuids": []},
    )

    _, alice_tok = await identities.api_key(alice)
    _, bob_tok = await identities.api_key(bob)

    script_runner(deps, "launch", {"state": "running", "runtime": {"pid": 50, "pgid": 51, "boot_id": "b", "runner_version": "1"}})
    pool_job = (await control.post(
        "/api/v1/jobs",
        json={"worker_id": pool_id, "name": "guest-train", "command": "python run.py", "gpu_count": 1, "storages": ["datasets"]},
        headers=bearer(bob_tok),
    )).json()
    assert pool_job["state"] == "running"

    # Even if personal telemetry still says GPU-A is idle, paired GPU claim prevents double-dispatch
    # and triggers preemption of Bob's pool job with 60 s grace.
    await register_worker(
        deps, peer_ip=PEER_PERSONAL, tags=["tag:wh-personal-alice"],
        worker_id=personal_id, name="alice-box", gpus=[gpu(0, uuid_str="GPU-A", busy=False)],
    )
    script_runner(deps, "stop", {"state": "running", "runtime": {"pid": 50, "pgid": 51, "boot_id": "b", "runner_version": "1"}}, job_id=pool_job["id"])
    alice_job = (await control.post(
        "/api/v1/jobs",
        json={"worker_id": personal_id, "name": "owner-train", "command": "python mine.py", "gpu_count": 1},
        headers=bearer(alice_tok),
    )).json()
    assert alice_job["state"] == "queued"

    # Wait briefly for the background preemption task spawned by submit_job to dispatch the runner stop.
    import asyncio
    if reconcile._background_stop_tasks:
        await asyncio.gather(*list(reconcile._background_stop_tasks))

    stop_calls = [c.command for c in deps.transport.calls if " stop " in c.command]  # type: ignore[attr-defined]
    assert any("--reason preempted --grace 60" in cmd for cmd in stop_calls)

    bob_events = await events_repo.list_events(deps.db, user_id=bob["id"], after=0, recipient=None)
    preempt_ev = next(e for e in bob_events if e["type"] == "job_preempting")
    details = json.loads(preempt_ev["details"])
    assert details["job_name"] == "guest-train"
    assert details["grace_seconds"] == 60
    assert details["reason"] == "owner_job_queued"


async def test_pool_does_not_retake_gpu_vacated_for_owner_and_watcher_owner_active_preempts(
    deps: Deps, control: httpx.AsyncClient, identities: Identities
) -> None:
    import asyncio

    await identities.admin()
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    storage_id = str(uuid.uuid4())
    named_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await storages_repo.insert_storage(tx, storage_id=storage_id, name="datasets", description="", now=deps.clock())
        await groups_repo.insert_group(
            tx, group_id=named_id, name="lab", kind="named",
            tailnet_tag="tag:wh-worker-lab", owner_user_id=None, now=deps.clock(),
        )
        await groups_repo.add_member(tx, named_id, alice["id"])
        await groups_repo.add_member(tx, named_id, bob["id"])

    personal_id = str(uuid.uuid4())
    pool_id = str(uuid.uuid4())
    await register_worker(
        deps, peer_ip=PEER_PERSONAL, tags=["tag:wh-personal-alice"],
        worker_id=personal_id, name="alice-box", gpus=[gpu(0, uuid_str="GPU-A", busy=False)],
    )
    await register_worker(
        deps, peer_ip=PEER_POOL, tags=["tag:wh-pool-alice"],
        worker_id=pool_id, name="alice-pool", gpus=[gpu(0, uuid_str="GPU-A", busy=False)],
        storages=[{"storage_id": storage_id, "path": "/data/datasets"}],
        pool_host={"owner_active": False, "memory_limit_mb": 32768, "oom_kill_count": 0, "pool_gpu_uuids": []},
    )
    _, alice_tok = await identities.api_key(alice)
    _, bob_tok = await identities.api_key(bob)

    # Bob submits two GPU jobs to the pool: j1 runs, j2 stays queued.
    script_runner(deps, "launch", {"state": "running", "runtime": {"pid": 50, "pgid": 51, "boot_id": "b", "runner_version": "1"}})
    j1 = (await control.post(
        "/api/v1/jobs",
        json={"worker_id": pool_id, "name": "guest-1", "command": "python 1.py", "gpu_count": 1, "storages": ["datasets"]},
        headers=bearer(bob_tok),
    )).json()
    j2 = (await control.post(
        "/api/v1/jobs",
        json={"worker_id": pool_id, "name": "guest-2", "command": "python 2.py", "gpu_count": 1, "storages": ["datasets"]},
        headers=bearer(bob_tok),
    )).json()
    assert j1["state"] == "running" and j2["state"] == "queued"

    # WorkerView for personal shows GPU-A unusable while pool holds it.
    personal_view = (await control.get(f"/api/v1/workers/{personal_id}", headers=bearer(alice_tok))).json()
    assert personal_view["gpus"][0]["usable"] is False

    # Alice submits her own GPU job. When j1 exits from preemption stop, Alice's job claims GPU-A
    # and Bob's queued j2 MUST NOT steal it first.
    script_runner(
        deps, "stop",
        {"state": "finished", "result": {"exit_code": 0, "signal": None, "finished_at": deps.clock(), "boot_id": "b", "descendants_exited": True, "stop_reason": "preempted", "oom": False}},
        job_id=j1["id"],
    )
    alice_job = (await control.post(
        "/api/v1/jobs",
        json={"worker_id": personal_id, "name": "owner-job", "command": "python mine.py", "gpu_count": 1},
        headers=bearer(alice_tok),
    )).json()
    if reconcile._background_stop_tasks:
        await asyncio.gather(*list(reconcile._background_stop_tasks))

    j1_after = (await control.get(f"/api/v1/jobs/{j1['id']}", headers=bearer(bob_tok))).json()
    j2_after = (await control.get(f"/api/v1/jobs/{j2['id']}", headers=bearer(bob_tok))).json()
    alice_after = (await control.get(f"/api/v1/jobs/{alice_job['id']}", headers=bearer(alice_tok))).json()
    assert j1_after["state"] == "stopped" and j1_after["stop_reason"] == "preempted"
    assert alice_after["state"] == "running"
    assert j2_after["state"] == "queued"

    # Finish Alice's job so j2 can launch, then trigger watcher owner_active preemption.
    alice_row = await jobs_repo.get_job(deps.db, alice_job["id"])
    assert alice_row is not None
    await dispatch.apply_result(deps, alice_row, {
        "state": "finished",
        "result": {"exit_code": 0, "signal": None, "finished_at": deps.clock(), "boot_id": "b", "descendants_exited": True, "stop_reason": None, "oom": False},
    })
    await dispatch.dispatch_worker(deps, pool_id)
    await launched(deps)
    j2_running = (await control.get(f"/api/v1/jobs/{j2['id']}", headers=bearer(bob_tok))).json()
    assert j2_running["state"] == "running"

    # Watcher reports owner_active=True on heartbeat -> preempts j2 with owner_active reason.
    script_runner(deps, "stop", {"state": "running", "runtime": {"pid": 52, "pgid": 53, "boot_id": "b", "runner_version": "1"}}, job_id=j2["id"])
    await register_worker(
        deps, peer_ip=PEER_POOL, tags=["tag:wh-pool-alice"],
        worker_id=pool_id, name="alice-pool", gpus=[gpu(0, uuid_str="GPU-A", busy=False)],
        storages=[{"storage_id": storage_id, "path": "/data/datasets"}],
        pool_host={"owner_active": True, "owner_active_reason": "owner_gpu_compute_512mb", "memory_limit_mb": 32768, "oom_kill_count": 0, "pool_gpu_uuids": ["GPU-A"]},
    )
    if reconcile._background_stop_tasks:
        await asyncio.gather(*list(reconcile._background_stop_tasks))
    j2_stopping = (await control.get(f"/api/v1/jobs/{j2['id']}", headers=bearer(bob_tok))).json()
    assert j2_stopping["state"] == "stopping"
    # Second reconcile pass must skip already-stopping job instead of re-issuing runner stop.
    before_calls = len(deps.transport.calls)  # type: ignore[attr-defined]
    pool_row = await workers_repo.get_worker(deps.db, pool_id)
    assert pool_row is not None
    await reconcile.preempt_pool_worker(deps, pool_row, reason="owner_gpu_compute_512mb")
    assert len(deps.transport.calls) == before_calls  # type: ignore[attr-defined]


async def test_oom_result_marks_job_failed_with_limit(
    deps: Deps, control: httpx.AsyncClient, identities: Identities
) -> None:
    await identities.admin()
    alice = await identities.user("alice")
    storage_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await storages_repo.insert_storage(tx, storage_id=storage_id, name="datasets", description="", now=deps.clock())

    pool_id = str(uuid.uuid4())
    await register_worker(
        deps, peer_ip=PEER_POOL, tags=["tag:wh-pool-alice"],
        worker_id=pool_id, name="alice-pool",
        storages=[{"storage_id": storage_id, "path": "/data/datasets"}],
        pool_host={"owner_active": False, "memory_limit_mb": 32768, "oom_kill_count": 0, "pool_gpu_uuids": []},
    )
    _, alice_tok = await identities.api_key(alice)
    script_runner(deps, "launch", {"state": "running", "runtime": {"pid": 50, "pgid": 51, "boot_id": "b", "runner_version": "1"}})
    job = (await control.post(
        "/api/v1/jobs",
        json={"worker_id": pool_id, "name": "memhog", "command": "python hog.py", "gpu_count": 1, "storages": ["datasets"]},
        headers=bearer(alice_tok),
    )).json()

    job_row = await jobs_repo.get_job(deps.db, job["id"])
    assert job_row is not None
    await dispatch.apply_result(deps, job_row, {
        "state": "finished",
        "result": {
            "exit_code": None,
            "signal": "SIGKILL",
            "finished_at": deps.clock(),
            "boot_id": "b",
            "descendants_exited": True,
            "stop_reason": None,
            "oom": True,
        },
    })
    updated = (await control.get(f"/api/v1/jobs/{job['id']}", headers=bearer(alice_tok))).json()
    assert updated["state"] == "failed"
    assert updated["failure_reason"] == "oom: guest memory limit 32768 MiB exceeded"
    evs = await events_repo.list_events(deps.db, user_id=alice["id"], after=0, recipient=None)
    failed_ev = next(e for e in evs if e["type"] == "job_failed")
    assert "32768 MiB" in json.loads(failed_ev["details"])["error"]
