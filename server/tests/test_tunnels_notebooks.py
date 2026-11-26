"""Tunnels, the owner-only reverse proxy and marimo notebooks (CONTRACTS §4.7)."""

from __future__ import annotations

import asyncio
import json
import shlex
import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import uvicorn
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from conftest import WEB_ORIGIN, Identities, bearer
from wh_server.app import create_control_app
from wh_server.database import Row
from wh_server.deps import Deps
from wh_server.repos import groups as groups_repo
from wh_server.repos import jobs as jobs_repo
from wh_server.repos import workers as workers_repo
from wh_server.services import runner_staging
from wh_server.testing.fakes import FakeWorkerTransport

TUNNELS = "/api/v1/tunnels"
NOTEBOOKS = "/api/v1/notebooks"
HARNESS = "/home/wh/.wh"
RUNNING = {"state": "running", "runtime": {"pid": 10, "pgid": 11, "boot_id": "b", "runner_version": "1"}}


# ── Loopback servers ──────────────────────────────────────────────────

async def upstream_app(scope: dict[str, Any], receive: Any, send: Any) -> None:
    """Echoes what it received: HTTP as JSON (with test headers), WebSocket messages verbatim."""
    headers = {k.decode(): v.decode() for k, v in scope["headers"]}
    seen = {
        "method": scope.get("method"),
        "path": scope["raw_path"].decode(),
        "query": scope["query_string"].decode(),
        "headers": headers,
    }
    if scope["type"] == "websocket":
        await receive()  # websocket.connect
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": json.dumps(seen)})
        while True:
            message = await receive()
            if message["type"] == "websocket.disconnect":
                return
            if message.get("text") is not None:
                await send({"type": "websocket.send", "text": message["text"]})
            else:
                await send({"type": "websocket.send", "bytes": message["bytes"]})
    if scope["type"] != "http":
        return
    body = b""
    while True:
        message = await receive()
        body += message.get("body", b"")
        if not message.get("more_body"):
            break
    payload = json.dumps({**seen, "body": body.decode()}).encode()
    await send({"type": "http.response.start", "status": 207, "headers": [
        (b"content-type", b"application/json"),
        (b"x-upstream", b"yes"),
        (b"keep-alive", b"timeout=5"),
        (b"set-cookie", b"app=1; Path=/; Domain=worker.example; HttpOnly"),
        (b"set-cookie", b"wh_session=forged; Path=/"),
        (b"location", b"/next?a=1"),
    ]})
    await send({"type": "http.response.body", "body": payload})


async def _serve(app: Any) -> AsyncIterator[int]:
    server = uvicorn.Server(uvicorn.Config(
        app, host="127.0.0.1", port=0, log_level="warning", lifespan="off", ws="websockets-sansio",
    ))
    task = asyncio.create_task(server.serve())
    while not server.started:
        if task.done():
            task.result()
        await asyncio.sleep(0.01)
    yield server.servers[0].sockets[0].getsockname()[1]
    server.should_exit = True
    await task


@pytest.fixture
async def upstream_port() -> AsyncIterator[int]:
    async for port in _serve(upstream_app):
        yield port


@pytest.fixture
async def control_port(deps: Deps) -> AsyncIterator[int]:
    """The control app on a real loopback listener (WebSockets need one)."""
    async for port in _serve(create_control_app(deps)):
        yield port


# ── Fixtures ──────────────────────────────────────────────────────────

async def add_worker(deps: Deps, owner: Row, *, address: str = "127.0.0.1") -> str:
    group = await groups_repo.get_personal_group(deps.db, owner["id"])
    assert group is not None
    worker_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await workers_repo.insert_worker(
            tx, worker_id=worker_id, name="laptop", kind="personal", group_id=group["id"],
            owner_user_id=owner["id"], now=deps.clock(),
        )
        await workers_repo.record_registration(tx, worker_id, fields={
            "tailnet_dns_name": "laptop.wh.test.", "tailnet_addresses": [address, "fd7a::1"],
            "ssh_user": "wh", "harness_dir": HARNESS, "status": "online",
        }, now=deps.clock())
    return worker_id


@pytest.fixture
async def world(deps: Deps, identities: Identities) -> dict[str, Any]:
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    _, alice_token = await identities.api_key(alice)
    _, bob_token = await identities.api_key(bob)
    return {
        "alice": alice, "bob": bob, "alice_key": bearer(alice_token), "bob_key": bearer(bob_token),
        "alice_token": alice_token, "worker": await add_worker(deps, alice),
    }


async def make_tunnel(control: httpx.AsyncClient, world: dict[str, Any], port: int) -> dict[str, Any]:
    response = await control.post(TUNNELS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "remote_port": port, "name": "app",
    })
    assert response.status_code == 201, response.text
    return response.json()


# ── Tunnels ───────────────────────────────────────────────────────────

async def test_tunnel_crud_is_owner_only(control: httpx.AsyncClient, world: dict[str, Any]) -> None:
    tunnel = await make_tunnel(control, world, 8080)
    assert tunnel["proxy_url"] == f"https://wh.test/api/v1/tunnels/{tunnel['id']}/proxy/"
    assert tunnel["worker_id"] == world["worker"] and tunnel["remote_port"] == 8080

    # bob cannot see alice's personal worker, nor her tunnel
    denied = await control.post(TUNNELS, headers=world["bob_key"], json={
        "worker_id": world["worker"], "remote_port": 8080, "name": "x",
    })
    assert denied.status_code == 404 and denied.json()["detail"]["code"] == "NOT_FOUND"
    assert (await control.get(TUNNELS, headers=world["bob_key"])).json() == []
    assert (await control.delete(f"{TUNNELS}/{tunnel['id']}", headers=world["bob_key"])).status_code == 404
    assert (await control.get(f"{TUNNELS}/{tunnel['id']}/proxy/", headers=world["bob_key"])).status_code == 404

    for port in (0, 65536):
        bad = await control.post(TUNNELS, headers=world["alice_key"], json={
            "worker_id": world["worker"], "remote_port": port, "name": "x",
        })
        assert bad.status_code == 422
    unknown = await control.post(TUNNELS, headers=world["alice_key"], json={
        "worker_id": str(uuid.uuid4()), "remote_port": 80, "name": "x",
    })
    assert unknown.status_code == 404

    assert [t["id"] for t in (await control.get(TUNNELS, headers=world["alice_key"])).json()] == [tunnel["id"]]
    assert (await control.delete(f"{TUNNELS}/{tunnel['id']}", headers=world["alice_key"])).status_code == 204
    assert (await control.get(TUNNELS, headers=world["alice_key"])).json() == []
    assert (await control.delete(f"{TUNNELS}/{tunnel['id']}", headers=world["alice_key"])).status_code == 404
    assert (await control.get(f"{TUNNELS}/{tunnel['id']}/proxy/", headers=world["alice_key"])).status_code == 404
    assert (await control.get(f"{TUNNELS}/{tunnel['id']}/proxy/")).status_code == 401


async def test_proxy_forwards_request_and_response(
    control: httpx.AsyncClient, world: dict[str, Any], upstream_port: int
) -> None:
    tunnel = await make_tunnel(control, world, upstream_port)
    prefix = f"{TUNNELS}/{tunnel['id']}/proxy"
    response = await control.put(
        f"{prefix}/a%20b/c?x=1&y=%2F",
        content=b"payload-bytes",
        headers={
            **world["alice_key"],
            "X-Custom": "kept",
            "Cookie": "wh_session=secret; app=1",
            "Connection": "keep-alive, x-hop",
            "X-Hop": "dropped",
        },
    )
    assert response.status_code == 207
    seen = response.json()
    assert seen["method"] == "PUT"
    assert seen["path"] == "/a%20b/c" and seen["query"] == "x=1&y=%2F"
    assert seen["body"] == "payload-bytes"
    upstream_headers = seen["headers"]
    assert upstream_headers["x-custom"] == "kept"
    assert upstream_headers["cookie"] == "app=1"
    assert "authorization" not in upstream_headers and "x-hop" not in upstream_headers
    assert upstream_headers["host"] == f"127.0.0.1:{upstream_port}"

    assert response.headers["x-upstream"] == "yes" and "keep-alive" not in response.headers
    assert response.headers["location"] == f"{prefix}/next?a=1"
    assert response.headers.get_list("set-cookie") == [f"app=1; Path={prefix}/; HttpOnly"]

    root = await control.get(prefix, headers=world["alice_key"])
    assert root.json()["path"] == "/" and root.json()["method"] == "GET"


async def test_upstream_resolver_is_injectable_and_uses_tailnet_ipv4(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], upstream_port: int
) -> None:
    worker = await add_worker(deps, world["alice"], address="100.64.0.20")
    calls: list[tuple[str, int]] = []

    def resolver(address: str, port: int) -> str:
        calls.append((address, port))
        return f"http://127.0.0.1:{upstream_port}"

    deps.tunnel_upstream = resolver
    created = await control.post(TUNNELS, headers=world["alice_key"], json={
        "worker_id": worker, "remote_port": 9999, "name": "via-tailnet",
    })
    response = await control.get(f"{TUNNELS}/{created.json()['id']}/proxy/x", headers=world["alice_key"])
    assert response.status_code == 207 and response.json()["path"] == "/x"
    assert calls == [("100.64.0.20", 9999)]


async def test_unreachable_upstream_is_502(control: httpx.AsyncClient, world: dict[str, Any]) -> None:
    tunnel = await make_tunnel(control, world, 1)
    response = await control.get(f"{TUNNELS}/{tunnel['id']}/proxy/", headers=world["alice_key"])
    assert response.status_code == 502 and response.json()["detail"]["code"] == "UPSTREAM_UNAVAILABLE"


async def test_cookie_mutations_through_proxy_need_same_origin(
    control: httpx.AsyncClient, identities: Identities, world: dict[str, Any], upstream_port: int
) -> None:
    tunnel = await make_tunnel(control, world, upstream_port)
    url = f"{TUNNELS}/{tunnel['id']}/proxy/api/save"
    session = await identities.web_session(world["alice"])
    cookie = {"Cookie": f"wh_session={session.cookie}"}

    # the proxied app's own same-origin request: no X-CSRF-Token needed
    same_origin = {**cookie, "Origin": WEB_ORIGIN, "Sec-Fetch-Site": "same-origin"}
    ok = await control.post(url, headers=same_origin, content=b"{}")
    assert ok.status_code == 207 and "cookie" not in ok.json()["headers"]

    for headers in (
        {**cookie, "Origin": WEB_ORIGIN, "Sec-Fetch-Site": "cross-site"},
        {**cookie, "Origin": WEB_ORIGIN, "Sec-Fetch-Site": "same-site"},
        {**cookie, "Origin": WEB_ORIGIN},
        {**cookie, "Origin": "https://evil.test", "Sec-Fetch-Site": "same-origin"},
        {**cookie, "Sec-Fetch-Site": "same-origin"},
    ):
        denied = await control.post(url, headers=headers, content=b"{}")
        assert denied.status_code == 403, headers
        assert denied.json()["detail"]["code"] == "ORIGIN_NOT_ALLOWED"

    assert (await control.get(url, headers=cookie)).status_code == 207  # safe methods need nothing
    # bearer calls carry no ambient authority: no origin rule
    assert (await control.post(url, headers=world["alice_key"], content=b"{}")).status_code == 207
    # a cookie of another user never reaches alice's tunnel
    bob_session = await identities.web_session(world["bob"])
    assert (await control.get(url, headers={"Cookie": f"wh_session={bob_session.cookie}"})).status_code == 404


async def test_websocket_echo_through_proxy(
    control: httpx.AsyncClient, identities: Identities, world: dict[str, Any],
    upstream_port: int, control_port: int,
) -> None:
    tunnel = await make_tunnel(control, world, upstream_port)
    url = f"ws://127.0.0.1:{control_port}{TUNNELS}/{tunnel['id']}/proxy/ws/kernel?session=1"

    async with connect(url, additional_headers={**world["alice_key"], "Cookie": "app=7; wh_session=x"}) as ws:
        hello = json.loads(await ws.recv())
        assert hello["path"] == "/ws/kernel" and hello["query"] == "session=1"
        assert "authorization" not in hello["headers"] and hello["headers"]["cookie"] == "app=7"
        await ws.send("ping")
        assert await ws.recv() == "ping"
        await ws.send(b"\x00\x01binary")
        assert await ws.recv() == b"\x00\x01binary"

    session = await identities.web_session(world["alice"])
    cookie = {"Cookie": f"wh_session={session.cookie}"}
    async with connect(url, additional_headers=cookie, origin=WEB_ORIGIN) as ws:  # type: ignore[arg-type]
        json.loads(await ws.recv())
        await ws.send("from-browser")
        assert await ws.recv() == "from-browser"

    for kwargs in ({"origin": "https://evil.test"}, {}):
        with pytest.raises(InvalidStatus) as refused:
            async with connect(url, additional_headers=cookie, **kwargs):
                pass
        assert refused.value.response.status_code == 403

    with pytest.raises(InvalidStatus):
        async with connect(url, additional_headers=world["bob_key"]):
            pass


# ── Notebooks ─────────────────────────────────────────────────────────

@pytest.fixture
def runner_asset(deps: Deps) -> None:
    path = deps.config.assets_dir / "runner" / "wh_runner.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"#!/usr/bin/env python3\n")


def script_runner(deps: Deps, command: str, view: dict[str, Any]) -> None:
    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    runner = runner_staging.load_runner(deps)
    transport.script(f"python3 {HARNESS}/bin/{runner.filename} {command}", stdout=json.dumps(view))


def job_script(deps: Deps, job_id: str) -> str:
    calls = deps.transport.calls  # type: ignore[attr-defined]
    writes = [c for c in calls if "python3 -c" in c.command and f"/jobs/{job_id}" in c.command]
    return json.loads(writes[-1].stdin)["script.sh"]["content"]


async def test_notebook_lifecycle(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None
) -> None:
    script_runner(deps, "launch", RUNNING)
    response = await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "/data/proj", "notebook_path": "nb.py",
    })
    assert response.status_code == 201, response.text
    notebook = response.json()
    assert notebook["state"] == "running" and notebook["worker_id"] == world["worker"]

    job = await jobs_repo.get_job(deps.db, notebook["job_id"])
    assert job is not None and job["gpu_count"] == 0 and job["cwd"] == "/data/proj"
    token = notebook["url"].split("access_token=", 1)[1]
    assert len(token) >= 32
    assert notebook["url"] == f"https://wh.test{TUNNELS}/{notebook['tunnel_id']}/proxy/?access_token={token}"
    expected = (
        f"printf '%s\\n' {shlex.quote(token)} | marimo -q edit --headless --skip-update-check "
        "--host 127.0.0.1 --port 28000 --token --token-password-file - nb.py"
    )
    assert job["command"] == expected
    assert job_script(deps, job["id"]) == f"#!/bin/bash\ncd /data/proj || exit 97\n{expected}\n"

    (tunnel,) = (await control.get(TUNNELS, headers=world["alice_key"])).json()
    assert tunnel["id"] == notebook["tunnel_id"] and tunnel["remote_port"] == 28000

    # the next notebook on the worker takes the next free port
    second = (await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "~",
    })).json()
    second_job = await jobs_repo.get_job(deps.db, second["job_id"])
    assert second_job is not None and "--port 28001 --token --token-password-file -" in second_job["command"]
    assert second_job["command"].endswith("--token-password-file -")

    # owner only
    assert (await control.get(f"{NOTEBOOKS}/{notebook['id']}", headers=world["bob_key"])).status_code == 404
    assert (await control.delete(f"{NOTEBOOKS}/{notebook['id']}", headers=world["bob_key"])).status_code == 404
    assert (await control.get(NOTEBOOKS, headers=world["bob_key"])).json() == []
    bob_attempt = await control.post(NOTEBOOKS, headers=world["bob_key"], json={
        "worker_id": world["worker"], "cwd": "/tmp",
    })
    assert bob_attempt.status_code == 404

    # deletion stops the job and closes the tunnel
    script_runner(deps, "stop", {"state": "finished", "result": {
        "exit_code": None, "signal": 15, "finished_at": None, "boot_id": "b",
        "descendants_exited": True, "stop_reason": "notebook_deleted",
    }})
    assert (await control.delete(f"{NOTEBOOKS}/{notebook['id']}", headers=world["alice_key"])).status_code == 204
    stopped = await jobs_repo.get_job(deps.db, notebook["job_id"])
    assert stopped is not None and stopped["state"] == "stopped" and stopped["stop_reason"] == "notebook_deleted"
    stop_calls = [c.command for c in deps.transport.calls if " stop " in c.command]  # type: ignore[attr-defined]
    assert stop_calls and f"/jobs/{notebook['job_id']}" in stop_calls[0]
    assert [t["id"] for t in (await control.get(TUNNELS, headers=world["alice_key"])).json()] == [second["tunnel_id"]]
    assert [n["id"] for n in (await control.get(NOTEBOOKS, headers=world["alice_key"])).json()] == [second["id"]]
    assert (await control.get(f"{NOTEBOOKS}/{notebook['id']}", headers=world["alice_key"])).status_code == 404

    # the freed port is reused
    third = (await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "/data/proj",
    })).json()
    third_job = await jobs_repo.get_job(deps.db, third["job_id"])
    assert third_job is not None and "--port 28000 " in third_job["command"]


async def test_notebook_state_follows_job(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None
) -> None:
    script_runner(deps, "launch", RUNNING)
    notebook = (await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "/data/proj",
    })).json()
    await jobs_repo.update_job(deps.db, notebook["job_id"], {"state": "lost"})
    view = (await control.get(f"{NOTEBOOKS}/{notebook['id']}", headers=world["alice_key"])).json()
    assert view["state"] == "failed"
    assert (await control.get(TUNNELS, headers=world["alice_key"])).json() == []
    listed = (await control.get(NOTEBOOKS, headers=world["alice_key"])).json()
    assert [n["state"] for n in listed] == ["failed"]


async def test_notebook_needs_an_online_worker(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None
) -> None:
    async with deps.db.transaction() as tx:
        await workers_repo.record_registration(tx, world["worker"], fields={"status": "offline"}, now=deps.clock())
    response = await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "/data/proj",
    })
    assert response.status_code == 409
    assert (await control.get(NOTEBOOKS, headers=world["alice_key"])).json() == []
    assert (await control.get(TUNNELS, headers=world["alice_key"])).json() == []


async def test_concurrent_notebooks_reserve_distinct_ports(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None
) -> None:
    """The port is reserved before marimo launches, so racing creations never share one."""
    script_runner(deps, "launch", RUNNING)
    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    original = transport.run

    async def slow_run(worker: Any, command: str, **kwargs: Any) -> Any:
        await asyncio.sleep(0.01)  # remote calls take time; other requests interleave
        return await original(worker, command, **kwargs)

    transport.run = slow_run  # type: ignore[method-assign]
    responses = await asyncio.gather(*(
        control.post(NOTEBOOKS, headers=world["alice_key"], json={"worker_id": world["worker"], "cwd": "/d"})
        for _ in range(3)
    ))
    assert [r.status_code for r in responses] == [201, 201, 201]
    tunnels = (await control.get(TUNNELS, headers=world["alice_key"])).json()
    assert sorted(t["remote_port"] for t in tunnels) == [28000, 28001, 28002]
    for response in responses:
        job = await jobs_repo.get_job(deps.db, response.json()["job_id"])
        tunnel = next(t for t in tunnels if t["id"] == response.json()["tunnel_id"])
        assert job is not None and f"--port {tunnel['remote_port']} " in job["command"]


async def test_notebook_port_released_when_job_submission_fails(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None
) -> None:
    async with deps.db.transaction() as tx:
        await workers_repo.record_registration(tx, world["worker"], fields={"status": "offline"}, now=deps.clock())
    rejected = await control.post(NOTEBOOKS, headers=world["alice_key"], json={"worker_id": world["worker"], "cwd": "/d"})
    assert rejected.status_code == 409
    async with deps.db.transaction() as tx:
        await workers_repo.record_registration(tx, world["worker"], fields={"status": "online"}, now=deps.clock())
    script_runner(deps, "launch", RUNNING)
    created = await control.post(NOTEBOOKS, headers=world["alice_key"], json={"worker_id": world["worker"], "cwd": "/d"})
    assert created.status_code == 201
    job = await jobs_repo.get_job(deps.db, created.json()["job_id"])
    assert job is not None and "--port 28000 " in job["command"]
