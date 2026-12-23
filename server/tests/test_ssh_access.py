"""SSH access: grants, error codes, the relay map and the listener sweep (CONTRACTS §4.3)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import shlex
import uuid
from typing import Any

import httpx
import pytest
from conftest import Identities, bearer

from wh_server.database import Row
from wh_server.deps import Deps
from wh_server.ports import TransportResult, WorkerRecord
from wh_server.repos import groups as groups_repo
from wh_server.repos import users as users_repo
from wh_server.repos import workers as workers_repo
from wh_server.services import identity, ssh_access
from wh_server.testing.fakes import FakeWorkerTransport

HARNESS = "/home/o'brien/my wh/harness"
HELPER = "python3 /usr/local/lib/wh/wh_listener.py"
DERPMAP_URL = "https://wh.test/api/v1/derpmap.json"
ADDRESS = "tc-secret-address"
HELPER_MISSING = {
    "exit_code": 2,
    "stderr": "python3: can't open file '/usr/local/lib/wh/wh_listener.py': [Errno 2] No such file or directory\n",
}
KEY = "nodekey:" + "0123456789abcdef" * 4
OTHER_KEY = "nodekey:" + "f" * 64
DAY = 24 * 60 * 60

@pytest.fixture(autouse=True)
def relay_and_helper(deps: Deps) -> None:
    deps.config = dataclasses.replace(deps.config, derp_host="derp.example")
    script(deps, "start", stdout=json.dumps({"address": ADDRESS}))
    script(deps, "stop", stdout=json.dumps({"stopped": True}))

def script(deps: Deps, command: str, **result: Any) -> None:
    deps.transport.script(f"{HELPER} {command} ", **result)  # type: ignore[attr-defined]

def helper_calls(deps: Deps) -> list[list[str]]:
    """Arguments of every helper call, as the worker's shell splits them."""
    return [shlex.split(call.command)[2:] for call in deps.transport.calls]  # type: ignore[attr-defined]

async def listeners(deps: Deps) -> list[Row]:
    return await deps.db.fetchall("SELECT * FROM ssh_listeners")

async def add_worker(
    deps: Deps, *, kind: str, group_id: str, owner: Row | None, status: str = "online"
) -> str:
    worker_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await workers_repo.insert_worker(
            tx, worker_id=worker_id, name="box", kind=kind, group_id=group_id,
            owner_user_id=owner["id"] if owner else None, now=deps.clock(),
        )
        await workers_repo.record_registration(tx, worker_id, fields={
            "tailnet_dns_name": "box.wh.test", "ssh_user": "wh", "harness_dir": HARNESS, "status": status,
        }, now=deps.clock())
    return worker_id

async def personal_worker(deps: Deps, owner: Row, **fields: Any) -> str:
    group = await groups_repo.get_personal_group(deps.db, owner["id"])
    assert group is not None
    return await add_worker(deps, **{"kind": "personal", "group_id": group["id"], "owner": owner, **fields})

async def lab_worker(deps: Deps, *members: Row) -> tuple[str, str]:
    """(group id, id of a shared worker) of a named group."""
    async with deps.db.transaction() as tx:
        await groups_repo.insert_group(
            tx, group_id="lab", name="lab", kind="named", tailnet_tag="tag:wh-group-lab",
            owner_user_id=None, now=deps.clock(),
        )
        await groups_repo.set_members(tx, "lab", [member["id"] for member in members])
    return "lab", await add_worker(deps, kind="shared", group_id="lab", owner=None)

async def set_status(deps: Deps, worker_id: str, status: str) -> None:
    await deps.db.execute("UPDATE workers SET status=? WHERE id=?", (status, worker_id))

@dataclasses.dataclass
class Caller:
    user: Row
    key: Row
    headers: dict[str, str]
    control: httpx.AsyncClient

    async def ssh(self, worker_id: str, client_key: str = KEY) -> httpx.Response:
        return await self.control.post(
            f"/api/v1/workers/{worker_id}/ssh", json={"client_key": client_key}, headers=self.headers
        )

    async def revoke_key(self, deps: Deps) -> None:
        await users_repo.revoke_api_key(deps.db, self.user["id"], self.key["id"], now=deps.clock())

async def make_caller(identities: Identities, control: httpx.AsyncClient, name: str) -> Caller:
    user = await identities.user(name)
    key, token = await identities.api_key(user)
    return Caller(user, key, bearer(token), control)

@pytest.fixture
async def alice(identities: Identities, control: httpx.AsyncClient) -> Caller:
    return await make_caller(identities, control, "alice")

@pytest.fixture
async def bob(identities: Identities, control: httpx.AsyncClient) -> Caller:
    return await make_caller(identities, control, "bob")

def assert_error(response: httpx.Response, status: int, code: str) -> str:
    assert response.status_code == status, response.text
    assert response.json()["detail"]["code"] == code
    return response.json()["detail"]["message"]

# ── Grant ─────────────────────────────────────────────────────────────

async def test_personal_worker_starts_a_listener(deps: Deps, alice: Caller) -> None:
    worker = await personal_worker(deps, alice.user)
    response = await alice.ssh(worker)
    assert response.status_code == 200, response.text
    assert response.json() == {"address": ADDRESS, "derpmap_url": DERPMAP_URL}

    [row] = await listeners(deps)
    assert (row["user_id"], row["worker_id"], row["client_key"]) == (alice.user["id"], worker, KEY)
    assert row["actor_id"] == f"api_key:{alice.key['id']}"
    assert helper_calls(deps) == [[
        "start", f"{HARNESS}/ssh/{row['id']}", "--allow", KEY, "--derpmap-url", DERPMAP_URL,
        "--records", f"{HARNESS}/sessions", "--user", "alice", "--hide-gpus", "0",
    ]]
    assert deps.transport.calls[0].timeout > 40  # type: ignore[attr-defined]

async def test_shared_worker_of_another_group_hides_gpus(
    deps: Deps, identities: Identities, alice: Caller
) -> None:
    _, worker = await lab_worker(deps, alice.user, await identities.user("bob"))
    assert (await alice.ssh(worker)).status_code == 200
    assert helper_calls(deps)[0][-2:] == ["--hide-gpus", "1"]

async def test_repeated_request_reuses_the_listener(
    deps: Deps, identities: Identities, alice: Caller
) -> None:
    worker = await personal_worker(deps, alice.user)
    await alice.ssh(worker)
    [first] = await listeners(deps)
    deps.clock.advance(3600)  # type: ignore[attr-defined]
    second_key, token = await identities.api_key(alice.user)
    alice.headers = bearer(token)
    await alice.ssh(worker)
    [second] = await listeners(deps)
    assert second == {
        **first, "actor_id": f"api_key:{second_key['id']}", "last_used_at": first["last_used_at"] + 3600,
    }
    assert helper_calls(deps)[0] == helper_calls(deps)[1]

    await alice.ssh(worker, OTHER_KEY)
    assert len(await listeners(deps)) == 2

async def test_requests_that_must_not_reach_the_worker(
    deps: Deps, identities: Identities, alice: Caller, control: httpx.AsyncClient
) -> None:
    bob = await identities.user("bob")
    mine = await personal_worker(deps, alice.user)
    invisible = await personal_worker(deps, bob)
    pool = await personal_worker(deps, alice.user, kind="pool")
    offline = await personal_worker(deps, alice.user, status="offline")

    assert_error(await alice.ssh(invisible), 404, "NOT_FOUND")
    assert_error(await alice.ssh("missing"), 404, "NOT_FOUND")
    assert_error(await alice.ssh(pool), 409, "POOL_UNSUPPORTED")
    assert_error(await alice.ssh(offline), 409, "WORKER_OFFLINE")
    anonymous = await control.post(f"/api/v1/workers/{mine}/ssh", json={"client_key": KEY})
    assert_error(anonymous, 401, "UNAUTHENTICATED")
    deps.config = dataclasses.replace(deps.config, derp_host=None)
    assert_error(await alice.ssh(mine), 503, "RELAY_NOT_CONFIGURED")

    assert helper_calls(deps) == []
    assert await listeners(deps) == []

@pytest.mark.parametrize("client_key", [
    "", "nodekey:", KEY[:-1], KEY + "0", KEY + "\n", " " + KEY, KEY.upper(), "nodekey:" + "A" * 64,
    "nodekey:" + "g" * 64, "privkey:" + "0" * 64,
])
async def test_malformed_client_key_is_rejected(deps: Deps, alice: Caller, client_key: str) -> None:
    worker = await personal_worker(deps, alice.user)
    assert (await alice.ssh(worker, client_key)).status_code == 422
    assert helper_calls(deps) == []

async def test_outdated_worker_image(deps: Deps, alice: Caller) -> None:
    worker = await personal_worker(deps, alice.user)
    await alice.ssh(worker)
    script(deps, "start", **HELPER_MISSING)
    assert_error(await alice.ssh(worker), 409, "WORKER_IMAGE_OUTDATED")
    assert await listeners(deps) == []

@pytest.mark.parametrize(("result", "message"), [
    ({"exit_code": 1, "stdout": json.dumps({"error": "no relay reachable"})}, "no relay reachable"),
    ({"exit_code": 124, "stderr": "timed out after 60s"}, "timed out after 60s"),
    ({"exit_code": 2, "stderr": "python3: can't open file 'x': [Errno 5] Input/output error"}, "Errno 5"),
])
async def test_failed_start_reports_the_error_and_keeps_the_row(
    deps: Deps, alice: Caller, result: dict[str, Any], message: str
) -> None:
    worker = await personal_worker(deps, alice.user)
    script(deps, "start", **result)
    assert message in assert_error(await alice.ssh(worker), 502, "LISTENER_FAILED")
    assert len(await listeners(deps)) == 1  # the listener may run after a lost reply

async def test_log_names_the_listener_but_no_secrets(
    deps: Deps, alice: Caller, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    worker = await personal_worker(deps, alice.user)
    await alice.ssh(worker)
    [row] = await listeners(deps)
    granted = [m for m in caplog.messages if row["id"] in m and worker in m and alice.user["id"] in m]
    assert granted
    script(deps, "start", exit_code=1, stdout=json.dumps({"error": f"log says {ADDRESS} {KEY}"}))
    await alice.ssh(worker)
    await users_repo.revoke_api_key(deps.db, alice.user["id"], alice.key["id"], now=deps.clock())
    await ssh_access.sweep_once(deps)
    assert await listeners(deps) == []
    own_records = [r.getMessage() for r in caplog.records if r.name.startswith("wh_server")]
    assert not any(ADDRESS in m or KEY in m for m in own_records)

# ── Sweep ─────────────────────────────────────────────────────────────

async def test_sweep_stops_after_key_revocation_but_keeps_other_listeners(
    deps: Deps, identities: Identities, alice: Caller
) -> None:
    worker = await personal_worker(deps, alice.user)
    await alice.ssh(worker)
    [revoked] = await listeners(deps)
    _, token = await identities.api_key(alice.user)
    alice.headers = bearer(token)
    await alice.ssh(worker, OTHER_KEY)
    await users_repo.revoke_api_key(deps.db, alice.user["id"], alice.key["id"], now=deps.clock())

    await ssh_access.sweep_once(deps)
    assert helper_calls(deps)[2:] == [["stop", f"{HARNESS}/ssh/{revoked['id']}"]]
    assert [row["client_key"] for row in await listeners(deps)] == [OTHER_KEY]

async def test_sweep_stops_for_a_disabled_user(deps: Deps, alice: Caller) -> None:
    await alice.ssh(await personal_worker(deps, alice.user))
    await identity.update_user(
        deps.db, alice.user["id"], display_name=None, disabled=True, is_admin=None, now=deps.clock()
    )
    await ssh_access.sweep_once(deps)
    assert helper_calls(deps)[-1][0] == "stop"
    assert await listeners(deps) == []

async def test_sweep_stops_when_the_worker_is_no_longer_visible(deps: Deps, alice: Caller) -> None:
    group_id, worker = await lab_worker(deps, alice.user)
    await alice.ssh(worker)
    async with deps.db.transaction() as tx:
        await groups_repo.set_members(tx, group_id, [])
    await ssh_access.sweep_once(deps)
    assert helper_calls(deps)[-1][0] == "stop"
    assert await listeners(deps) == []

async def test_sweep_stops_after_a_day_without_use(deps: Deps, alice: Caller) -> None:
    worker = await personal_worker(deps, alice.user)
    await alice.ssh(worker)
    deps.clock.advance(DAY - 1)  # type: ignore[attr-defined]
    await alice.ssh(worker)
    deps.clock.advance(DAY)  # type: ignore[attr-defined]
    await ssh_access.sweep_once(deps)
    assert [call[0] for call in helper_calls(deps)] == ["start", "start"]
    deps.clock.advance(1)  # type: ignore[attr-defined]
    await ssh_access.sweep_once(deps)
    assert helper_calls(deps)[-1][0] == "stop"
    assert await listeners(deps) == []

async def test_failed_stop_keeps_the_row_and_is_retried(deps: Deps, alice: Caller) -> None:
    await alice.ssh(await personal_worker(deps, alice.user))
    await users_repo.revoke_api_key(deps.db, alice.user["id"], alice.key["id"], now=deps.clock())
    script(deps, "stop", exit_code=1, stdout=json.dumps({"error": "tailcat does not exit"}))
    await ssh_access.sweep_once(deps)
    assert len(await listeners(deps)) == 1
    script(deps, "stop", stdout=json.dumps({"stopped": True}))
    await ssh_access.sweep_once(deps)
    assert await listeners(deps) == []

async def test_stop_on_an_image_without_the_helper_deletes_the_row(deps: Deps, alice: Caller) -> None:
    await alice.ssh(await personal_worker(deps, alice.user))
    await alice.revoke_key(deps)
    script(deps, "stop", **HELPER_MISSING)
    await ssh_access.sweep_once(deps)
    assert helper_calls(deps)[-1][0] == "stop"
    assert await listeners(deps) == []

async def test_offline_worker_keeps_its_row_until_it_returns(deps: Deps, alice: Caller) -> None:
    worker = await personal_worker(deps, alice.user)
    await alice.ssh(worker)
    await users_repo.revoke_api_key(deps.db, alice.user["id"], alice.key["id"], now=deps.clock())
    await set_status(deps, worker, "offline")
    await ssh_access.sweep_once(deps)
    assert len(helper_calls(deps)) == 1 and len(await listeners(deps)) == 1
    await set_status(deps, worker, "online")
    await ssh_access.sweep_once(deps)
    assert await listeners(deps) == []

class GatedTransport(FakeWorkerTransport):
    """Holds every call of one helper command on one worker until ``release`` is set."""

    def __init__(self, responses: dict[str, TransportResult], held: str, worker_id: str) -> None:
        super().__init__(responses=responses)
        self.held = held
        self.worker_id = worker_id
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def run(self, worker: WorkerRecord, command: str, **options: Any) -> TransportResult:
        result = await super().run(worker, command, **options)
        if worker.id == self.worker_id and command.startswith(f"{HELPER} {self.held} "):
            self.entered.set()
            await self.release.wait()
        return result

def gate(deps: Deps, held: str, worker_id: str) -> GatedTransport:
    deps.transport = gated = GatedTransport(deps.transport.responses, held, worker_id)  # type: ignore[attr-defined]
    return gated

async def test_grant_during_a_stop_starts_a_new_listener_afterwards(deps: Deps, alice: Caller) -> None:
    await alice.ssh(await personal_worker(deps, alice.user))
    [old] = await listeners(deps)
    deps.clock.advance(DAY + 1)  # type: ignore[attr-defined]
    gated = gate(deps, "stop", old["worker_id"])

    sweep = asyncio.create_task(ssh_access.sweep_once(deps))
    await gated.entered.wait()
    grant = asyncio.create_task(alice.ssh(old["worker_id"]))
    _, waiting = await asyncio.wait({grant}, timeout=0.2)
    assert waiting and [call[0] for call in helper_calls(deps)] == ["stop"]
    gated.release.set()
    await sweep
    assert (await grant).status_code == 200
    [new] = await listeners(deps)
    assert new["id"] != old["id"]
    assert helper_calls(deps)[1][:2] == ["start", f"{HARNESS}/ssh/{new['id']}"]

@pytest.mark.parametrize(("end", "status", "code"), [
    ("revoke key", 401, "UNAUTHENTICATED"),
    ("leave group", 404, "NOT_FOUND"),
    ("lose admin", 404, "NOT_FOUND"),
])
async def test_queued_requests_lose_access_with_the_running_one(
    deps: Deps, alice: Caller, end: str, status: int, code: str
) -> None:
    is_admin = end == "lose admin"
    group_id, worker = await lab_worker(deps, *([] if is_admin else [alice.user]))
    await deps.db.execute("UPDATE users SET is_admin=? WHERE id=?", (is_admin, alice.user["id"]))
    gated = gate(deps, "start", worker)
    running = asyncio.create_task(alice.ssh(worker))
    await gated.entered.wait()
    queued = [asyncio.create_task(alice.ssh(worker)) for _ in range(3)]
    done, _ = await asyncio.wait(queued, timeout=0.2)
    assert not done

    async with asyncio.timeout(5):  # the database is usable during the remote call
        if end == "revoke key":
            await alice.revoke_key(deps)
        elif end == "leave group":
            async with deps.db.transaction() as tx:
                await groups_repo.set_members(tx, group_id, [])
        else:
            await deps.db.execute("UPDATE users SET is_admin=0 WHERE id=?", (alice.user["id"],))
        # A new request is refused without waiting, so it cannot keep the lock busy.
        assert_error(await alice.ssh(worker), status, code)
        await ssh_access.sweep_once(deps)  # skips the listener while it starts
    assert [call[0] for call in helper_calls(deps)] == ["start"]

    gated.release.set()
    assert (await running).status_code == 200
    for response in await asyncio.gather(*queued):
        assert_error(response, status, code)
    await ssh_access.sweep_once(deps)
    assert [call[0] for call in helper_calls(deps)] == ["start", "stop"]
    assert await listeners(deps) == []

async def test_hanging_grant_does_not_delay_the_sweep_of_others(
    deps: Deps, alice: Caller, bob: Caller
) -> None:
    await alice.ssh(await personal_worker(deps, alice.user))
    await alice.revoke_key(deps)
    hanging = await personal_worker(deps, bob.user)
    gated = gate(deps, "start", hanging)
    grant = asyncio.create_task(bob.ssh(hanging))
    await gated.entered.wait()
    async with asyncio.timeout(5):
        await ssh_access.sweep_once(deps)
    assert [row["user_id"] for row in await listeners(deps)] == [bob.user["id"]]
    gated.release.set()
    assert (await grant).status_code == 200

async def test_hanging_stop_does_not_delay_later_passes(
    deps: Deps, alice: Caller, bob: Caller, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ssh_access, "SWEEP_INTERVAL_SECONDS", 0.01)
    hanging = await personal_worker(deps, bob.user)
    await bob.ssh(hanging)
    await alice.ssh(await personal_worker(deps, alice.user))
    await bob.revoke_key(deps)
    gated = gate(deps, "stop", hanging)
    loop = asyncio.create_task(ssh_access.loop(deps))
    try:
        await gated.entered.wait()
        await alice.revoke_key(deps)
        async with asyncio.timeout(5):
            while len(await listeners(deps)) > 1:
                await asyncio.sleep(0.01)
    finally:
        loop.cancel()
        await asyncio.wait({loop})
    assert [row["user_id"] for row in await listeners(deps)] == [bob.user["id"]]
    assert [call.worker_id for call in gated.calls].count(hanging) == 1  # not stopped twice at once

# ── Relay map ─────────────────────────────────────────────────────────

async def test_derp_map_is_public(deps: Deps, control: httpx.AsyncClient) -> None:
    deps.config = dataclasses.replace(deps.config, derp_port=8443, derp_stun_port=3479)
    response = await control.get("/api/v1/derpmap.json")
    assert response.status_code == 200
    assert response.json() == {"Regions": {"900": {
        "RegionID": 900,
        "RegionCode": "wh",
        "RegionName": "Worker Harness",
        "Nodes": [{
            "Name": "900a", "RegionID": 900, "HostName": "derp.example", "DERPPort": 8443, "STUNPort": 3479,
        }],
    }}}

async def test_derp_map_without_a_relay(deps: Deps, control: httpx.AsyncClient) -> None:
    deps.config = dataclasses.replace(deps.config, derp_host=None)
    assert_error(await control.get("/api/v1/derpmap.json"), 404, "NOT_FOUND")
