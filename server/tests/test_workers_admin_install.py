"""Admin groups/storages, storage write verification and install tokens (CONTRACTS §4.2, §4.3, §7)."""

from __future__ import annotations

import uuid
from pathlib import Path

import httpx
import pytest

from conftest import Identities, WebSession, bearer
from wh_server.app import create_registration_app
from wh_server.deps import Deps
from wh_server.errors import HeadscaleError
from wh_server.ports import TailnetIdentity, TransportResult, WorkerRecord
from wh_server.repos import groups as groups_repo
from wh_server.repos import workers as workers_repo
from wh_server.services import identity
from wh_server.services import storages as storages_service
from wh_server.testing.fakes import FakeClock, PreauthKeyCall

PEER = "100.64.0.10"

@pytest.fixture
async def admin_session(identities: Identities) -> WebSession:
    return await identities.web_session(await identities.admin())

# ── Groups ────────────────────────────────────────────────────────────

async def test_named_group_lifecycle(
    deps: Deps, identities: Identities, admin_session: WebSession
) -> None:
    control = identities.control
    bob = (await control.post(
        "/api/v1/admin/users",
        json={"username": "bob", "display_name": "Bob"},
        headers=admin_session.headers,
    )).json()
    # User creation never touches Headscale; personal tags are ensured at install redeem.
    assert deps.headscale.tags == []

    created = await control.post("/api/v1/admin/groups", json={"name": "gpu-lab"}, headers=admin_session.headers)
    assert created.status_code == 201, created.text
    group = created.json()
    assert group["kind"] == "named" and group["tailnet_tag"] == "tag:wh-worker-gpu-lab"
    assert group["members"] == [] and group["storages"] == []
    assert "tag:wh-worker-gpu-lab" in deps.headscale.tags

    duplicate = await control.post("/api/v1/admin/groups", json={"name": "gpu-lab"}, headers=admin_session.headers)
    assert duplicate.status_code == 409
    bad = await control.post("/api/v1/admin/groups", json={"name": "Bad Name"}, headers=admin_session.headers)
    assert bad.status_code == 422

    members = await control.put(
        f"/api/v1/admin/groups/{group['id']}/members", json={"user_ids": [bob["id"]]}, headers=admin_session.headers
    )
    assert members.status_code == 200
    assert [m["username"] for m in members.json()["members"]] == ["bob"]

    storage = (await control.post(
        "/api/v1/admin/storages", json={"name": "scratch", "description": "fast"}, headers=admin_session.headers
    )).json()
    assert storage["marker"] == ".wh-storage"
    storages = await control.put(
        f"/api/v1/admin/groups/{group['id']}/storages", json={"storage_ids": [storage["id"]]}, headers=admin_session.headers
    )
    assert [s["id"] for s in storages.json()["storages"]] == [storage["id"]]
    unknown = await control.put(
        f"/api/v1/admin/groups/{group['id']}/storages", json={"storage_ids": [str(uuid.uuid4())]}, headers=admin_session.headers
    )
    assert unknown.status_code == 422

    personal = await groups_repo.get_personal_group(deps.db, bob["id"])
    immutable = await control.put(
        f"/api/v1/admin/groups/{personal['id']}/members", json={"user_ids": []}, headers=admin_session.headers
    )
    assert immutable.status_code == 409

    listed = (await control.get("/api/v1/admin/groups", headers=admin_session.headers)).json()
    assert {g["name"] for g in listed} >= {"gpu-lab", "shared", "bob", "root"}

    _, bob_token = await identities.api_key(bob)
    visible = (await control.get("/api/v1/storages", headers=bearer(bob_token))).json()
    assert [s["name"] for s in visible] == ["scratch"]
    assert (await control.get("/api/v1/admin/groups", headers=bearer(bob_token))).status_code == 403

async def test_bootstrap_does_not_touch_headscale(deps: Deps) -> None:
    await identity.bootstrap_admin(
        deps.db, username="root", display_name="Root", password_hash="x", now=deps.clock(),
    )
    assert deps.headscale.tags == [] and deps.headscale.preauth_keys == []

async def test_user_creation_survives_headscale_outage(
    deps: Deps, identities: Identities, admin_session: WebSession
) -> None:
    """F0: creating a user commits without Headscale, so an outage cannot turn it into a 500."""
    async def down(tag: str) -> None:
        raise HeadscaleError("GET /api/v1/policy: connection refused")

    deps.headscale.ensure_tag = down  # type: ignore[method-assign]
    created = await identities.control.post(
        "/api/v1/admin/users", json={"username": "carol", "display_name": "Carol"}, headers=admin_session.headers
    )
    assert created.status_code == 201, created.text

async def test_group_creation_headscale_outage_is_502_without_group(
    deps: Deps, identities: Identities, admin_session: WebSession
) -> None:
    async def down(tag: str) -> None:
        raise HeadscaleError("PUT /api/v1/policy: HTTP 503")

    deps.headscale.ensure_tag = down  # type: ignore[method-assign]
    failed = await identities.control.post("/api/v1/admin/groups", json={"name": "lab"}, headers=admin_session.headers)
    assert failed.status_code == 502
    assert failed.json()["detail"]["code"] == "HEADSCALE_UNAVAILABLE"
    assert await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-lab") is None

async def test_redeem_headscale_outage_is_502_and_keeps_token(
    deps: Deps, identities: Identities, assets: Path
) -> None:
    alice = await identities.user("alice")
    _, token = await identities.api_key(alice)
    control = identities.control
    view = (await control.post(
        "/api/v1/workers/personal/install-tokens", json={"kind": "persistent"}, headers=bearer(token)
    )).json()
    original = deps.headscale.create_preauth_key

    async def down(**kwargs: object) -> str:
        raise HeadscaleError("POST /api/v1/preauthkey: timed out")

    deps.headscale.create_preauth_key = down  # type: ignore[method-assign]
    failed = await control.post(f"/api/v1/install/{view['token']}/redeem", json={"hostname": "laptop"})
    assert failed.status_code == 502
    assert failed.json()["detail"]["code"] == "HEADSCALE_UNAVAILABLE"
    deps.headscale.create_preauth_key = original  # type: ignore[method-assign]
    redeemed = await control.post(f"/api/v1/install/{view['token']}/redeem", json={"hostname": "laptop"})
    assert redeemed.status_code == 200, redeemed.text

# ── Storage verification ─────────────────────────────────────────────

class ProbeTransport:
    """One shared in-memory share keyed by probe file name; readers in ``blind`` never see it."""

    def __init__(self, blind: set[str] | None = None) -> None:
        self.files: dict[str, str] = {}
        self.blind = blind or set()
        self.calls: list[tuple[str, str]] = []
        self.written: list[str] = []

    async def run(self, worker: WorkerRecord, command: str, *, stdin: bytes | None = None, timeout: float = 60) -> TransportResult:
        self.calls.append((worker.name, command))
        if stdin is not None:
            target = command.rsplit("mv -f ", 1)[1].split(" ")[1].strip("'")
            self.written.append(target)
            self.files[target.rsplit("/", 1)[1]] = stdin.decode()
            return TransportResult(exit_code=0, stdout="", stderr="")
        probe = command.removeprefix("cat ").strip("'").rsplit("/", 1)[1]
        if worker.name in self.blind or probe not in self.files:
            return TransportResult(exit_code=1, stdout="", stderr="No such file")
        return TransportResult(exit_code=0, stdout=self.files[probe], stderr="")

async def _register(deps: Deps, registration: httpx.AsyncClient, name: str, node_id: str, storages: list[dict[str, str]]) -> str:
    deps.tailnet.identities[PEER] = TailnetIdentity(
        node_id=node_id, hostname=name, dns_name=f"{name}.wh.test", addresses=[PEER], tags=["tag:wh-worker-shared"]
    )
    worker_id = str(uuid.uuid4())
    body = {
        "worker_id": worker_id, "name": name, "ssh_user": "wh", "harness_dir": "/h",
        "machine_id_hash": None, "boot_id": "b", "daemon_version": "1", "gpus": [],
        "cpu": {"cores": 1, "load1": 0.0, "used_percent": 0.0}, "ram": {"total_gb": 1, "used_gb": 0},
        "disk": {"total_gb": 1, "used_gb": 0}, "storages": storages,
    }
    response = await registration.post("/register", json=body)
    assert response.status_code == 200, response.text
    return worker_id

async def _no_sleep(_seconds: float) -> None:
    return None

async def test_verify_writer_and_readers(
    deps: Deps, clock: FakeClock, identities: Identities, admin_session: WebSession, registration: httpx.AsyncClient
) -> None:
    control = identities.control
    storage = (await control.post("/api/v1/admin/storages", json={"name": "data"}, headers=admin_session.headers)).json()
    first = await _register(deps, registration, "w1", "n1", [{"storage_id": storage["id"], "path": "/data/data"}])
    clock.advance(1)
    second = await _register(deps, registration, "w2", "n2", [{"storage_id": storage["id"], "path": "/data/data"}])
    clock.advance(1)
    third = await _register(deps, registration, "w3", "n3", [{"storage_id": storage["id"], "path": "/data/data/"}])
    clock.advance(1)
    misplaced = await _register(deps, registration, "w4", "n4", [{"storage_id": storage["id"], "path": "/data/Data"}])
    transport = ProbeTransport(blind={"w3"})
    deps.transport = transport

    result = await storages_service.verify_storage(deps, storage["id"], sleep=_no_sleep)
    assert result["writer"] == {"worker_id": first, "worker_name": "w1", "path": "/data/data"}
    by_worker = {r["worker_id"]: r for r in result["results"]}
    assert by_worker[first]["role"] == "writer" and by_worker[first]["ok"]
    assert by_worker[second]["role"] == "reader" and by_worker[second]["ok"]
    assert by_worker[second]["write_verified_at"] == clock()
    assert not by_worker[third]["ok"] and by_worker[third]["write_verified_at"] is None
    assert by_worker[third]["error"]
    # A non-canonical holder takes no part: listed, never probed.
    assert by_worker[misplaced] == {
        "worker_id": misplaced, "worker_name": "w4", "path": "/data/Data", "role": "skipped",
        "ok": False, "write_verified_at": None, "error": "non-canonical path /data/Data",
    }
    assert not any(name == "w4" for name, _ in transport.calls)
    # 30 s of 250 ms polling: 121 reads for the blind reader.
    assert sum(1 for name, _ in transport.calls if name == "w3") == 121
    assert len(transport.written) == 1 and transport.written[0].startswith("/data/data/.wh-probe-")

    view = (await control.get(f"/api/v1/workers/{second}", headers=admin_session.headers)).json()
    assert view["storages"][0]["write_verified_at"] == clock()
    view = (await control.get(f"/api/v1/workers/{third}", headers=admin_session.headers)).json()
    assert view["storages"][0]["write_verified_at"] is None

async def test_verify_with_only_non_canonical_holders_has_null_writer(
    deps: Deps, identities: Identities, admin_session: WebSession, registration: httpx.AsyncClient
) -> None:
    control = identities.control
    storage = (await control.post("/api/v1/admin/storages", json={"name": "data"}, headers=admin_session.headers)).json()
    laptop = await _register(deps, registration, "laptop", "n1", [{"storage_id": storage["id"], "path": "/data/data-x"}])
    result = await storages_service.verify_storage(deps, storage["id"], sleep=_no_sleep)
    assert result["writer"] is None
    assert [(r["worker_id"], r["role"], r["ok"], r["error"]) for r in result["results"]] == [
        (laptop, "skipped", False, "non-canonical path /data/data-x")
    ]
    assert deps.transport.calls == []

async def test_verify_reader_mismatch(
    deps: Deps, clock: FakeClock, identities: Identities, admin_session: WebSession, registration: httpx.AsyncClient
) -> None:
    control = identities.control
    storage = (await control.post("/api/v1/admin/storages", json={"name": "data"}, headers=admin_session.headers)).json()
    await _register(deps, registration, "w1", "n1", [{"storage_id": storage["id"], "path": "/data/data"}])
    clock.advance(1)
    reader = await _register(deps, registration, "w2", "n2", [{"storage_id": storage["id"], "path": "/data/data"}])
    deps.transport.script("cat ", stdout="stale content")
    result = await storages_service.verify_storage(deps, storage["id"], sleep=_no_sleep)
    by_worker = {r["worker_id"]: r for r in result["results"]}
    assert by_worker[reader]["ok"] is False
    assert by_worker[reader]["error"] == "probe content mismatch"
    writes = [call for call in deps.transport.calls if call.stdin is not None]
    assert len(writes) == 1 and len(writes[0].stdin) == 64

async def test_verify_without_workers_has_null_writer(
    identities: Identities, admin_session: WebSession
) -> None:
    control = identities.control
    storage = (await control.post("/api/v1/admin/storages", json={"name": "data"}, headers=admin_session.headers)).json()
    response = await control.post(f"/api/v1/admin/storages/{storage['id']}/verify", headers=admin_session.headers)
    assert response.status_code == 200
    assert response.json()["writer"] is None and response.json()["results"] == []
    missing = await control.post(f"/api/v1/admin/storages/{uuid.uuid4()}/verify", headers=admin_session.headers)
    assert missing.status_code == 404

# ── Install tokens ────────────────────────────────────────────────────

@pytest.fixture
def assets(deps: Deps) -> Path:
    root = deps.config.assets_dir / "worker"
    (root / "install").mkdir(parents=True)
    (root / "install" / "install.sh.tmpl").write_text("#!/bin/bash\nURL='{{PUBLIC_URL}}'\nTOKEN='{{TOKEN}}'\nKIND='{{KIND}}'\n")
    (root / "install" / "wh-worker.service.tmpl").write_text("[Service]\nExecStart=%h/start-wh.sh\n")
    (root / "install" / "wh-worker-pool.service.tmpl").write_text(
        "[Service]\nMemoryMax={{MEMORY_MAX}}\nExecStart=%h/start-wh.sh --pool\n"
    )
    (root / "wh-pool-watch.py").write_text("#!/usr/bin/env python3\nprint('watch')\n")
    (root / "start-wh.sh").write_text("#!/bin/bash\necho start\n")
    return root

async def test_group_install_token_single_use_and_bundle(
    deps: Deps, identities: Identities, admin_session: WebSession, assets: Path
) -> None:
    control = identities.control
    storage = (await control.post("/api/v1/admin/storages", json={"name": "data"}, headers=admin_session.headers)).json()
    group = (await control.post("/api/v1/admin/groups", json={"name": "lab"}, headers=admin_session.headers)).json()
    await control.put(f"/api/v1/admin/groups/{group['id']}/storages", json={"storage_ids": [storage["id"]]}, headers=admin_session.headers)

    issued = await control.post(f"/api/v1/admin/groups/{group['id']}/install-tokens", json={}, headers=admin_session.headers)
    assert issued.status_code == 200, issued.text
    view = issued.json()
    token = view["token"]
    assert view["kind"] == "persistent" and view["group_id"] == group["id"]
    assert view["command"] == f"curl -fsSL https://wh.test/install/{token} | bash"
    assert view["expires_at"] == deps.clock() + 3600

    for path in (f"/install/{token}", f"/api/v1/install/{token}"):
        script = await control.get(path)
        assert script.status_code == 200
        assert script.headers["content-type"].startswith("text/x-shellscript")
        assert script.text == f"#!/bin/bash\nURL='https://wh.test'\nTOKEN='{token}'\nKIND='persistent'\n"

    redeemed = await control.post(f"/api/v1/install/{token}/redeem", json={"hostname": "gpu7", "machine_id_hash": None})
    assert redeemed.status_code == 200, redeemed.text
    bundle = redeemed.json()
    assert bundle["authkey"] == "hskey-1"
    assert bundle["tags"] == ["tag:wh-worker-lab"]
    assert bundle["login_server"] == "https://hs.test"
    assert bundle["orchestrator_registration_url"] == deps.config.registration_url
    assert bundle["worker_kind"] == "shared" and bundle["group_id"] == group["id"]
    assert bundle["worker_name"] == "gpu7"
    assert bundle["image"] == "docker://example/wh-worker:test"
    assert [s["id"] for s in bundle["required_storages"]] == [storage["id"]]
    assert bundle["files"] == {
        "start-wh.sh": "#!/bin/bash\necho start\n",
        "wh-worker.service": "[Service]\nExecStart=%h/start-wh.sh\n",
    }
    assert "lease" not in bundle and "lease_token" not in bundle
    assert deps.headscale.preauth_keys == [PreauthKeyCall(("tag:wh-worker-lab",), False, False, 3600)]

    again = await control.post(f"/api/v1/install/{token}/redeem", json={"hostname": "gpu7"})
    assert again.status_code == 404
    assert (await control.get(f"/install/{token}")).status_code == 404

async def test_install_token_expires(
    deps: Deps, clock: FakeClock, identities: Identities, admin_session: WebSession, assets: Path
) -> None:
    control = identities.control
    shared = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    token = (await control.post(
        f"/api/v1/admin/groups/{shared['id']}/install-tokens", json={"ttl_seconds": 60}, headers=admin_session.headers
    )).json()["token"]
    clock.advance(61)
    assert (await control.get(f"/install/{token}")).status_code == 404
    assert (await control.post(f"/api/v1/install/{token}/redeem", json={"hostname": "h"})).status_code == 404
    assert deps.headscale.preauth_keys == []

async def test_personal_persistent_install(
    deps: Deps, identities: Identities, assets: Path
) -> None:
    alice = await identities.user("alice")
    _, token = await identities.api_key(alice)
    control = identities.control
    view = (await control.post(
        "/api/v1/workers/personal/install-tokens", json={"kind": "persistent"}, headers=bearer(token)
    )).json()
    personal = await groups_repo.get_personal_group(deps.db, alice["id"])
    assert view["group_id"] == personal["id"] and view["kind"] == "persistent"
    bundle = (await control.post(f"/api/v1/install/{view['token']}/redeem", json={"hostname": "laptop"})).json()
    assert bundle["tags"] == ["tag:wh-personal-alice"]
    assert bundle["worker_kind"] == "personal" and bundle["worker_name"] == "laptop"
    assert deps.headscale.preauth_keys == [
        PreauthKeyCall(("tag:wh-personal-alice",), False, False, 3600),
        PreauthKeyCall(("tag:wh-pool-alice",), False, False, 3600),
    ]
    assert deps.headscale.tags == ["tag:wh-personal-alice", "tag:wh-pool-alice"]  # ensured lazily at redeem
    assert bundle["pool"]["tags"] == ["tag:wh-pool-alice"]
    assert bundle["pool"]["worker_kind"] == "pool"
    assert bundle["pool"]["worker_name"] == "laptop-pool"
    assert bundle["pool"]["hostname"] == "wh-pool-" + bundle["pool"]["worker_id"].replace("-", "")[:8]
    assert "wh-worker-pool.service" in bundle["files"]
    assert "wh-pool-watch.py" in bundle["files"]
    # The server assigns the worker id; the display name stays separate from the hostname.
    assert str(uuid.UUID(bundle["worker_id"])) == bundle["worker_id"]
    assert bundle["hostname"] == "wh-personal-" + bundle["worker_id"].replace("-", "")[:8]
    deps.tailnet.identities[PEER] = TailnetIdentity(
        node_id="n-laptop", hostname=bundle["hostname"], dns_name=f"{bundle['hostname']}.wh.test",
        addresses=[PEER], tags=["tag:wh-personal-alice"],
    )
    registration_app = httpx.ASGITransport(app=create_registration_app(deps), client=(PEER, 50000))
    async with httpx.AsyncClient(transport=registration_app, base_url="http://wh-orch:12888") as registration:
        registered = await registration.post("/register", json={
            "worker_id": bundle["worker_id"], "name": bundle["worker_name"], "ssh_user": "alice",
            "harness_dir": "/h",
        })
    assert registered.status_code == 200, registered.text
    worker = (await control.get(f"/api/v1/workers/{bundle['worker_id']}", headers=bearer(token))).json()
    assert (worker["name"], worker["hostname"]) == ("laptop", bundle["hostname"])

async def test_personal_ephemeral_install_creates_local_lease(
    deps: Deps, identities: Identities, assets: Path
) -> None:
    alice = await identities.user("alice")
    _, token = await identities.api_key(alice)
    control = identities.control
    spec = {"name": "extra", "launcher": "local", "gpu_count": 1, "walltime_seconds": 7200}
    rejected = await control.post(
        "/api/v1/workers/personal/install-tokens",
        json={"kind": "ephemeral", "lease": {**spec, "launcher": "slurm"}},
        headers=bearer(token),
    )
    assert rejected.status_code == 422
    view = (await control.post(
        "/api/v1/workers/personal/install-tokens", json={"kind": "ephemeral", "lease": spec}, headers=bearer(token)
    )).json()
    assert view["kind"] == "ephemeral"
    bundle = (await control.post(f"/api/v1/install/{view['token']}/redeem", json={"hostname": "box"})).json()
    assert bundle["tags"] == ["tag:wh-ephemeral"]
    assert bundle["worker_kind"] == "ephemeral" and bundle["worker_name"] == "extra"
    assert bundle["lease_token"]
    lease = bundle["lease"]
    assert lease["owner"]["id"] == alice["id"] and lease["spec"]["launcher"] == "local"
    assert lease["state"] == "reserved"
    # The join key lives as long as the admission deadline (max_pending_seconds).
    assert deps.headscale.preauth_keys[-1] == PreauthKeyCall(("tag:wh-ephemeral",), True, False, 86400)
    assert bundle["worker_id"] == lease["worker_id"]
    assert bundle["hostname"] == "wh-ephemeral-" + lease["worker_id"].replace("-", "")[:8]
    assert "tag:wh-ephemeral" in deps.headscale.tags
    worker = await workers_repo.get_worker(deps.db, lease["worker_id"])
    assert worker["kind"] == "ephemeral" and worker["owner_user_id"] == alice["id"]
    again = await control.post(f"/api/v1/install/{view['token']}/redeem", json={"hostname": "box"})
    assert again.status_code == 404
