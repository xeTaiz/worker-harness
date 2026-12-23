"""End-to-end: real server, worker daemon, runner, client, MCP server and installer on loopback.

Run with ``cd server && ~/.local/bin/uv run pytest ../tests/e2e``.

The control and registration apps run under uvicorn on an event loop in a
background thread (so the test body may block on subprocesses), with the real
background loops at short intervals. Outbound ports are fakes except the
worker transport, which runs commands on this host (``LocalShellTransport``):
every "worker" is this machine, reached as Tailnet peer ``127.0.0.1``.
The scenarios share one stack and run in file order.
"""

from __future__ import annotations

import asyncio
import hashlib
import http.server
import json
import os
import shutil
import signal
import socket
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, TypeVar

import httpx
import pytest
import uvicorn
from argon2 import PasswordHasher

from wh_server.app import create_control_app, create_registration_app
from wh_server.auth.credentials import PasswordService
from wh_server.background import run_background
from wh_server.config import Config
from wh_server.database import Database
from wh_server.deps import Deps
from wh_server.ports import TailnetIdentity
from wh_server.services import identity, leases, reconcile, registration, workers
from wh_server.testing.fakes import FakeHeadscaleClient, FakeTailnetResolver
from wh_server.testing.local_transport import LocalShellTransport

REPO = Path(__file__).resolve().parents[2]
DAEMON = REPO / "worker" / "daemon" / "wh_worker_daemon.py"
MCP_MAIN = REPO / "client" / "src" / "mcp" / "main.ts"
FAKE_APPTAINER = REPO / "worker" / "tests" / "fake_apptainer.sh"
PASSWORD = "correct horse battery"
PEER = "127.0.0.1"
TUNNEL_DOMAIN = "t.wh-e2e.test"  # tunnel hosts reach the loopback control port via the Host header
WORKER_ADDRESS = "100.64.0.7"  # the personal worker's Tailnet IPv4 (proxied to loopback)
IMAGE = "oras://docker.io/xetaiz/wh-worker:forreal-sif"
T = TypeVar("T")

# Fake CLIs append `[name, *argv]` as one JSON line to $FAKE_LOG.
RECORD_ARGV = (
    "#!/bin/bash\n"
    'python3 -c \'import json, os, sys; '
    'open(os.environ["FAKE_LOG"], "a").write(json.dumps([os.path.basename(sys.argv[1])] + sys.argv[2:]) + "\\n")\' '
    '"$0" "$@"\n'
)


def bun() -> str:
    path = shutil.which("bun") or str(Path.home() / ".bun" / "bin" / "bun")
    if not Path(path).exists():
        pytest.fail("bun is required for the client scenarios")
    return path


def executable(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    path.chmod(0o755)
    return path


def wait_for(probe: Callable[[], T | None], *, timeout: float, what: str, interval: float = 0.25) -> T:
    deadline = time.monotonic() + timeout
    while True:
        value = probe()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out after {timeout:g}s waiting for {what}")
        time.sleep(interval)


def bound_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((PEER, 0))
    return sock


def node(tag: str, node_id: str) -> TailnetIdentity:
    return TailnetIdentity(
        node_id=node_id, hostname=node_id, dns_name=f"{node_id}.wh.test.", addresses=[WORKER_ADDRESS], tags=[tag]
    )


class FastHeartbeatResponse(registration.RegisterResponse):
    """The daemon clamps heartbeats to >= 5 s; 30 s would make the lease stop flow slow."""

    heartbeat_seconds: int = 5


class Stack:
    """Both listeners, the background loops and the fakes, on one event loop in a thread."""

    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        assets = tmp / "assets"
        shutil.copytree(REPO / "worker", assets / "worker", ignore=shutil.ignore_patterns("tests", "__pycache__"))
        (assets / "runner").mkdir()
        shutil.copy(REPO / "runner" / "wh_runner.py", assets / "runner" / "wh_runner.py")
        shutil.copytree(REPO / "client" / "install", assets / "client" / "install", ignore=shutil.ignore_patterns("tests", "__pycache__"))
        (tmp / "headscale-key").write_text("unused\n")
        self._control_sock, self._registration_sock = bound_socket(), bound_socket()
        control_port = self._control_sock.getsockname()[1]
        registration_port = self._registration_sock.getsockname()[1]
        self.url = f"http://{PEER}:{control_port}"
        self.registration_url = f"http://{PEER}:{registration_port}"
        self.config = Config.from_env({
            "WH_DB_PATH": str(tmp / "wh.sqlite"),
            "WH_PUBLIC_URL": self.url,
            "WH_WEB_ORIGIN": self.url,
            "WH_WEB_DIR": str(REPO / "web"),
            "WH_HEADSCALE_URL": "https://hs.wh.test",
            "WH_HEADSCALE_API_KEY_FILE": str(tmp / "headscale-key"),
            "WH_WORKER_IMAGE": IMAGE,
            "WH_ASSETS_DIR": str(assets),
            "WH_API_PORT": str(control_port),
            "WH_REGISTRATION_PORT": str(registration_port),
            "WH_REGISTRATION_URL": self.registration_url,
            "WH_TUNNEL_DOMAIN": TUNNEL_DOMAIN,
        })
        self.tailnet = FakeTailnetResolver()
        self.headscale = FakeHeadscaleClient()
        self.transport = LocalShellTransport()
        self.upstream_addresses: list[str] = []
        self.loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self.loop.run_forever, name="wh-e2e-server", daemon=True)
        self._thread.start()
        self.deps: Deps = self.call(self._boot())
        wait_for(lambda: all(server.started for server in self._servers), timeout=15, what="uvicorn startup")

    def call(self, coro: Any, timeout: float = 30) -> Any:
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)

    def _tunnel_upstream(self, address: str, port: int) -> str:
        self.upstream_addresses.append(address)
        return f"http://{PEER}:{port}"

    async def _boot(self) -> Deps:
        db = await Database.open(self.config.db_path)
        deps = Deps(
            db=db,
            config=self.config,
            tailnet=self.tailnet,
            transport=self.transport,
            headscale=self.headscale,
            passwords=PasswordService(PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)),
            tunnel_upstream=self._tunnel_upstream,
        )
        self._servers = [
            uvicorn.Server(uvicorn.Config(create_control_app(deps), log_level="warning", proxy_headers=False)),
            uvicorn.Server(uvicorn.Config(create_registration_app(deps), log_level="warning", proxy_headers=False)),
        ]
        self._tasks = [
            asyncio.create_task(self._servers[0].serve(sockets=[self._control_sock])),
            asyncio.create_task(self._servers[1].serve(sockets=[self._registration_sock])),
        ]
        self._background = asyncio.create_task(run_background(deps, restart_delay=0.5))
        return deps

    async def _shutdown(self) -> None:
        for server in self._servers:
            server.should_exit = True
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._background.cancel()
        await asyncio.gather(self._background, return_exceptions=True)
        await self.deps.db.close()

    def close(self) -> None:
        try:
            self.call(self._shutdown())
        finally:
            self.loop.call_soon_threadsafe(self.loop.stop)
            self._thread.join(10)
            self._control_sock.close()
            self._registration_sock.close()


class Daemon:
    """The real worker daemon as a subprocess (logs kept for failure messages)."""

    def __init__(self, tmp: Path, name: str, env: dict[str, str]) -> None:
        self.log = tmp / f"{name}.log"
        self.wh_dir = Path(env["WH_DIR"])
        with self.log.open("w") as handle:
            self.process = subprocess.Popen(["python3", str(DAEMON)], env=env, stdout=handle, stderr=subprocess.STDOUT)

    def output(self) -> str:
        return self.log.read_text()

    def stop(self) -> int:
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
        return self.process.wait(15)


def base_env(tmp: Path) -> dict[str, str]:
    """Hermetic environment: tmp HOME/XDG dirs and a failing ``nvidia-smi`` first on PATH.

    The daemon also probes ``/usr/bin/nvidia-smi`` by absolute path, so leaving it off PATH
    would still report this host's GPUs; a failing one on PATH ends the probe with no GPUs.
    """
    fake_bin = tmp / "bin"
    executable(fake_bin / "nvidia-smi", "#!/bin/sh\nexit 9\n")
    home = tmp / "home"
    home.mkdir(exist_ok=True)
    return {
        "PATH": f"{fake_bin}:{Path(bun()).parent}:/usr/bin:/bin",
        "HOME": str(home),
        "XDG_STATE_HOME": str(tmp / "state"),
        "XDG_CONFIG_HOME": str(home / ".config"),
        "USER": os.environ.get("USER", "tester"),
        "LANG": "C.UTF-8",
    }


# ── Shared state ─────────────────────────────────────────────────────


@pytest.fixture(scope="module")
def tmp(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("e2e")


@pytest.fixture(scope="module")
def stack(tmp: Path) -> Iterator[Stack]:
    with pytest.MonkeyPatch.context() as patch:
        # The loops read these module constants on every pass.
        patch.setattr(reconcile, "PASS_INTERVAL_SECONDS", 0.3)
        patch.setattr(workers, "SWEEP_INTERVAL_SECONDS", 0.5)
        patch.setattr(leases, "EXPIRY_INTERVAL_SECONDS", 0.5)
        patch.setattr(registration, "RegisterResponse", FastHeartbeatResponse)
        stack = Stack(tmp / "server")
        try:
            yield stack
        finally:
            stack.close()


class World:
    """Users, credentials and the personal worker, created once through the real flows."""

    def __init__(self, stack: Stack, tmp: Path) -> None:
        self.stack = stack
        self.tmp = tmp
        self.env = base_env(tmp)
        self.http = httpx.Client(base_url=stack.url, timeout=60, trust_env=False)
        self.daemons: list[Daemon] = []

    def api(self, method: str, path: str, *, expect: int = 200, **kwargs: Any) -> Any:
        headers = {"Authorization": f"Bearer {self.token}", **kwargs.pop("headers", {})}
        response = self.http.request(method, f"/api/v1{path}", headers=headers, **kwargs)
        assert response.status_code == expect, f"{method} {path}: {response.status_code} {response.text}"
        return response.json() if response.content else None

    def admin(self, method: str, path: str, *, expect: int = 200, **kwargs: Any) -> Any:
        response = self.http.request(method, f"/api/v1{path}", headers=self.admin_headers, **kwargs)
        assert response.status_code == expect, f"{method} {path}: {response.status_code} {response.text}"
        return response.json() if response.content else None

    def client_env(self) -> dict[str, str]:
        return {**self.env, "WH_ORCHESTRATOR_URL": self.stack.url, "WH_API_KEY": self.token}

    def start_daemon(self, name: str, **env: str) -> Daemon:
        wh_dir = self.tmp / name
        daemon = Daemon(self.tmp, name, {
            **self.env,
            "WH_DIR": str(wh_dir),
            "WH_REGISTRATION_URL": self.stack.registration_url,
            "WH_WORKER_NAME": name,
            "SSH_USER": self.env["USER"],
            **env,
        })
        self.daemons.append(daemon)
        return daemon

    def worker(self, worker_id: str) -> dict[str, Any]:
        return self.api("GET", f"/workers/{worker_id}")


@pytest.fixture(scope="module")
def world(stack: Stack, tmp: Path) -> Iterator[World]:
    world = World(stack, tmp)
    # 1. Bootstrap through the service (what `wh-server bootstrap-admin` runs).
    stack.call(identity.bootstrap_admin(
        stack.deps.db, username="root", display_name="Root",
        password_hash=stack.call(stack.deps.passwords.hash(PASSWORD)), now=time.time(),
    ))
    login = world.http.post("/api/v1/auth/login", json={"username": "root", "password": PASSWORD},
                            headers={"Origin": stack.url})
    assert login.status_code == 200, login.text
    cookie = login.cookies["wh_session"]
    world.http.cookies.clear()
    world.admin_headers = {"Cookie": f"wh_session={cookie}", "Origin": stack.url,
                           "X-CSRF-Token": login.json()["csrf_token"]}

    # 2. Admin creates alice and an invite; alice enrolls for her API key.
    alice = world.admin("POST", "/admin/users", expect=201, json={"username": "alice", "display_name": "Alice"})
    invite = world.admin("POST", f"/admin/users/{alice['id']}/invites", expect=201, json={})
    enrolled = world.http.post("/api/v1/enroll", json={"invite_code": invite["code"], "label": "e2e", "password": PASSWORD})
    assert enrolled.status_code == 200, enrolled.text
    assert enrolled.json()["orchestrator_url"] == stack.url
    world.alice = enrolled.json()["user"]
    world.token = enrolled.json()["api_key"]["token"]

    # A storage required by alice's personal group, visible to her worker.
    world.storage = world.admin("POST", "/admin/storages", expect=201, json={"name": "datasets"})
    groups = world.admin("GET", "/admin/groups")
    personal = next(g for g in groups if g["kind"] == "personal" and g["tailnet_tag"] == "tag:wh-personal-alice")
    world.admin("PUT", f"/admin/groups/{personal['id']}/storages", json={"storage_ids": [world.storage["id"]]})
    share = tmp / "shares" / "datasets"
    share.mkdir(parents=True)
    (share / ".wh-storage").write_text(world.storage["id"] + "\n")
    world.share = share
    try:
        yield world
    finally:
        for daemon in world.daemons:
            if daemon.process.poll() is None:
                daemon.process.kill()
                daemon.process.wait(10)
        world.http.close()


@pytest.fixture(scope="module")
def personal(world: World) -> dict[str, Any]:
    """3. The real daemon as alice's personal worker, registered with its storage observed.

    Outside a container the daemon sees the share at its host path, not at the canonical
    ``/data/datasets``, so the required storage degrades the worker (CONTRACTS §4.3, §7).
    """
    world.stack.tailnet.identities[PEER] = node("tag:wh-personal-alice", "node-personal")
    daemon = world.start_daemon("alice-laptop", WH_STORAGE_ROOTS=str(world.share))
    world.personal_daemon = daemon

    def registered() -> dict[str, Any] | None:
        assert daemon.process.poll() is None, daemon.output()
        for worker in world.api("GET", "/workers"):
            if worker["kind"] == "personal" and worker["status"] != "offline" and worker["storages"]:
                return worker
        return None

    worker = wait_for(registered, timeout=20, what="the personal worker to register")
    assert [s["storage_id"] for s in worker["storages"]] == [world.storage["id"]]
    assert worker["storages"][0]["path"] == str(world.share)
    reason = f"storage datasets at {world.share}, expected /data/datasets"
    assert worker["storages"][0]["path_ok"] is False and worker["storages"][0]["path_error"] == reason
    assert worker["missing_storages"] == []
    assert worker["status"] == "degraded" and worker["health_reasons"] == [reason]
    assert worker["gpus"] == []
    assert worker["group"]["kind"] == "personal"
    machine_id = Path("/etc/machine-id").read_text().strip()
    assert worker["machine_id_hash"] == hashlib.sha256(machine_id.encode()).hexdigest()
    return worker


# ── Client scenarios ─────────────────────────────────────────────────

CLIENT_SCRIPT = """
import { WhApi } from %(api)s;
const api = new WhApi();
const [workerId, cwd] = process.argv.slice(2);
const job = await api.createJob({ worker_id: workerId, name: "e2e-hello", command: "echo hello; sleep 1; echo done", cwd });
let current = job;
const deadline = Date.now() + 30_000;
while (!["finished", "failed", "stopped", "lost"].includes(current.state) && Date.now() < deadline) {
  await Bun.sleep(250);
  current = await api.getJob(job.id);
}
const logs = await api.getJobLogs(job.id);
const events = await (await api.fetchRaw("/events", { query: { once: 1 } })).json();
console.log(JSON.stringify({ submitted: job, final: current, logs, events }));
"""


def test_cpu_job_through_the_client(world: World, personal: dict[str, Any]) -> None:
    script = world.tmp / "client-run.ts"
    script.write_text(CLIENT_SCRIPT % {"api": json.dumps(str(REPO / "client" / "src" / "api.ts"))})
    cwd = world.tmp / "jobs-cwd"
    cwd.mkdir()
    result = subprocess.run(
        [bun(), str(script), personal["id"], str(cwd)], env=world.client_env(),
        capture_output=True, text=True, timeout=90,
    )
    assert result.returncode == 0, result.stderr
    out = json.loads(result.stdout)
    assert out["submitted"]["state"] in ("starting", "running", "finished")
    final = out["final"]
    assert final["state"] == "finished", final
    assert final["exit_code"] == 0 and final["owner"]["username"] == "alice"
    assert out["logs"]["lines"] == ["hello", "done"]
    types = {(e["type"], e["job_id"]) for e in out["events"]}
    assert {("job_started", final["id"]), ("job_finished", final["id"])} <= types
    # The orchestrator staged the runner and ran the job in the reported harness dir.
    job_dir = world.personal_daemon.wh_dir / "harness" / "jobs" / final["id"]
    assert json.loads((job_dir / "result.json").read_text())["descendants_exited"] is True
    assert list((world.personal_daemon.wh_dir / "harness" / "bin").glob("wh_runner-*.py"))


def mcp_call(process: subprocess.Popen[str], lines: list[str], message: dict[str, Any]) -> dict[str, Any] | None:
    assert process.stdin is not None
    process.stdin.write(json.dumps(message) + "\n")
    process.stdin.flush()
    if "id" not in message:
        return None

    def reply() -> dict[str, Any] | None:
        for line in lines:
            frame = json.loads(line)
            if frame.get("id") == message["id"]:
                return frame
        assert process.poll() is None, "MCP server exited"
        return None

    return wait_for(reply, timeout=30, what=f"MCP reply to {message['method']}")


def test_mcp_server_lists_the_personal_worker(world: World, personal: dict[str, Any]) -> None:
    process = subprocess.Popen(
        [bun(), str(MCP_MAIN), "--client-key", "e2e"], env=world.client_env(), cwd=str(REPO / "client"),
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    lines: list[str] = []

    def pump() -> None:
        assert process.stdout is not None
        for line in process.stdout:
            lines.append(line)

    threading.Thread(target=pump, daemon=True).start()
    try:
        init = mcp_call(process, lines, {
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "e2e", "version": "0"}},
        })
        assert init is not None and init["result"]["serverInfo"]["name"] == "worker-harness"
        mcp_call(process, lines, {"jsonrpc": "2.0", "method": "notifications/initialized"})
        tools = mcp_call(process, lines, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        assert tools is not None and {t["name"] for t in tools["result"]["tools"]} == {"wh_read", "wh_dispatch"}
        call = mcp_call(process, lines, {
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "wh_read", "arguments": {"action": "list_workers"}},
        })
        assert call is not None and not call["result"].get("isError"), call
        details = call["result"]["structuredContent"]["details"]
        assert [w["id"] for w in details] == [personal["id"]]
        text = call["result"]["content"][0]["text"]
        assert "alice-laptop" in text and "this machine" in text
    finally:
        process.terminate()
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            process.kill()


def process_gone(pid: int) -> bool:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except FileNotFoundError:
        return True
    return stat.rsplit(")", 1)[1].split()[0] == "Z"


def group_members(pgid: int) -> list[int]:
    members = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            try:
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            except OSError:
                continue
            if int(fields[2]) == pgid and fields[0] != "Z":
                members.append(int(entry.name))
    return members


def test_stop_flow(world: World, personal: dict[str, Any]) -> None:
    job = world.api("POST", "/jobs", expect=201, json={
        "worker_id": personal["id"], "name": "e2e-sleep", "command": "sleep 300", "cwd": str(world.tmp),
    })
    job = wait_for(lambda: (j := world.api("GET", f"/jobs/{job['id']}"))["state"] == "running" and j,
                   timeout=15, what="the sleep job to run")
    runtime = json.loads((world.personal_daemon.wh_dir / "harness" / "jobs" / job["id"] / "runtime.json").read_text())
    assert group_members(runtime["pgid"]), "the job's process group should be alive"

    stopped = world.api("POST", f"/jobs/{job['id']}/stop", json={"reason": "e2e stop"})
    if stopped["state"] != "stopped":  # the reconciler finishes it otherwise
        stopped = wait_for(lambda: (j := world.api("GET", f"/jobs/{job['id']}"))["state"] == "stopped" and j,
                           timeout=15, what="the job to be stopped")
    assert stopped["stop_reason"] == "e2e stop"
    assert stopped["finished_at"] is not None
    assert process_gone(runtime["pid"])
    assert group_members(runtime["pgid"]) == []
    events = world.api("GET", "/events", params={"once": 1})
    assert ("job_stopped", job["id"]) in {(e["type"], e["job_id"]) for e in events}


def test_tunnel_origin(world: World, personal: dict[str, Any]) -> None:
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            body = (
                f"tunnel-ok {self.path} auth={self.headers.get('Authorization')} "
                f"cookie={self.headers.get('Cookie')}"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            pass

    upstream = http.server.ThreadingHTTPServer((PEER, 0), Handler)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    try:
        tunnel = world.api("POST", "/tunnels", expect=201, json={
            "worker_id": personal["id"], "remote_port": upstream.server_address[1], "name": "web",
        })
        label = tunnel["id"].replace("-", "")[:12]
        port = world.stack.url.rsplit(":", 1)[1]
        assert tunnel["origin"] == f"http://{label}.{TUNNEL_DOMAIN}:{port}"
        tunnel_host = {"Host": tunnel["origin"].removeprefix("http://")}

        # 1. Bearer request to the tunnel origin (Host header on the loopback control port).
        response = world.http.get("/hello?x=1", headers={**tunnel_host, "Authorization": f"Bearer {world.token}"})
        assert response.status_code == 200, response.text
        assert response.text == "tunnel-ok /hello?x=1 auth=None cookie=None"
        assert world.stack.upstream_addresses[-1] == WORKER_ADDRESS
        assert world.http.get("/hello", headers=tunnel_host).status_code == 401

        # 2. Ticket exchange sets the host-only wh_tunnel cookie; the cookie then works alone.
        ticket = world.api("POST", f"/tunnels/{tunnel['id']}/ticket")
        assert ticket["url"].startswith(f"{tunnel['origin']}/__wh/auth?ticket=")
        path = ticket["url"].removeprefix(tunnel["origin"])
        exchanged = world.http.get(path, headers=tunnel_host)
        assert exchanged.status_code == 303 and exchanged.headers["location"] == "/"
        set_cookie = exchanged.headers["set-cookie"]
        assert set_cookie.startswith("wh_tunnel=") and "domain" not in set_cookie.lower()
        cookie = exchanged.cookies["wh_tunnel"]
        world.http.cookies.clear()
        by_cookie = world.http.get("/page", headers={**tunnel_host, "Cookie": f"wh_tunnel={cookie}; app=1"})
        assert by_cookie.status_code == 200, by_cookie.text
        assert by_cookie.text == "tunnel-ok /page auth=None cookie=app=1"
        assert world.http.get(path, headers=tunnel_host).status_code == 401  # tickets work once

        # 3. The control origin no longer proxies.
        old = world.http.get(f"/api/v1/tunnels/{tunnel['id']}/proxy/hello",
                             headers={"Authorization": f"Bearer {world.token}"})
        assert old.status_code in (404, 405) and not old.text.startswith("tunnel-ok")

        # 4. The control session cookie is not accepted on the tunnel origin.
        login = world.http.post("/api/v1/auth/login", json={"username": "alice", "password": PASSWORD},
                                headers={"Origin": world.stack.url})
        assert login.status_code == 200, login.text
        assert "domain" not in login.headers["set-cookie"].lower()
        session = login.cookies["wh_session"]
        world.http.cookies.clear()
        rejected = world.http.get("/hello", headers={**tunnel_host, "Cookie": f"wh_session={session}"})
        assert rejected.status_code == 401

        world.api("DELETE", f"/tunnels/{tunnel['id']}", expect=204)
        gone = world.http.get("/page", headers={**tunnel_host, "Cookie": f"wh_tunnel={cookie}"})
        assert gone.status_code == 404
    finally:
        upstream.shutdown()
        upstream.server_close()


# ── Lease ────────────────────────────────────────────────────────────


def test_local_lease_lifecycle(world: World, personal: dict[str, Any]) -> None:
    # One peer address, one identity: retire the personal worker first.
    assert world.personal_daemon.stop() == 0
    token = f"whl_{uuid.uuid4().hex}"
    grant = world.api("POST", "/leases", expect=201, json={
        "request_id": "e2e-lease-1",
        "token_hash": hashlib.sha256(token.encode()).hexdigest(),
        "spec": {"name": "e2e-eph", "launcher": "local", "gpu_count": 0, "walltime_seconds": 600},
        "initial_job": {"name": "initial", "command": "echo initial-job", "gpu_count": 0, "cwd": str(world.tmp)},
    })
    assert grant["tags"] == ["tag:wh-ephemeral"]
    assert grant["orchestrator_registration_url"] == world.stack.registration_url
    assert grant["authkey"].startswith("hskey-")
    lease_id, worker_id, job_id = grant["lease"]["id"], grant["worker_id"], grant["initial_job_id"]
    assert world.api("GET", f"/jobs/{job_id}")["state"] == "waiting_for_worker"

    world.stack.tailnet.identities[PEER] = node("tag:wh-ephemeral", "node-eph")
    token_file = world.tmp / "lease.token"
    token_file.write_text(token + "\n")
    daemon = world.start_daemon(
        "e2e-eph-host", WH_WORKER_ID=worker_id, WH_LEASE_ID=lease_id, WH_LEASE_TOKEN_FILE=str(token_file),
        WH_VISIBLE_GPUS="",
    )
    lease = wait_for(lambda: (l := world.api("GET", f"/leases/{lease_id}"))["state"] == "ready" and l,
                     timeout=20, what="the lease to become ready")
    assert lease["ready_at"] is not None
    job = wait_for(lambda: (j := world.api("GET", f"/jobs/{job_id}"))["state"] == "finished" and j,
                   timeout=20, what="the initial job to finish")
    assert job["lease_id"] == lease_id and job["exit_code"] == 0
    assert world.api("GET", f"/jobs/{job_id}/logs")["lines"] == ["initial-job"]
    view = world.worker(worker_id)
    assert view["kind"] == "ephemeral" and view["name"] == "e2e-eph" and view["lease"]["state"] == "ready"

    ended = world.api("PATCH", f"/leases/{lease_id}", json={"state": "ended", "reason": "e2e done", "observed_at": time.time()})
    assert ended["state"] == "ended"
    # The worker is still online: its Tailnet node stays until it has seen the stop.
    assert world.stack.headscale.deleted_nodes == []
    assert daemon.process.wait(20) == 0, daemon.output()
    assert "orchestrator requested stop" in daemon.output()
    assert (daemon.wh_dir / "stop-requested").exists()
    events = world.api("GET", "/events", params={"once": 1})
    types = {(e["type"], e["lease_id"]) for e in events}
    assert {("worker_ready", lease_id), ("lease_ended", lease_id)} <= types


# ── Installer ────────────────────────────────────────────────────────


def read_calls(log: Path) -> list[list[str]]:
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


def env_file(path: Path) -> dict[str, str]:
    out = subprocess.run(["env", "-i", "bash", "-c", f"set -a; . {path}; env -0"],
                         capture_output=True, text=True, check=True).stdout
    return dict(item.split("=", 1) for item in out.split("\0") if "=" in item)


def installer_host(world: World, name: str) -> tuple[dict[str, str], Path]:
    root = world.tmp / name
    fake_bin = root / "bin"
    for tool in ("systemctl", "systemd-run"):
        executable(fake_bin / tool, RECORD_ARGV)
    executable(fake_bin / "apptainer", RECORD_ARGV + 'case "$1" in\n'
               '  pull) echo sif >"$3" ;;\n'
               '  inspect) echo \'exec /usr/local/bin/wh-entrypoint "$@"\' ;;\n'
               '  exec) exit 0 ;;\n'
               "esac\n")
    executable(fake_bin / "nvidia-smi", "#!/bin/sh\nexit 9\n")
    home = root / "home"
    home.mkdir(parents=True)
    env = {
        "PATH": f"{fake_bin}:/usr/bin:/bin", "HOME": str(home), "USER": world.env["USER"],
        "LANG": "C.UTF-8", "FAKE_LOG": str(root / "calls.jsonl"),
    }
    return env, root


def run_installer(world: World, body: dict[str, Any], name: str) -> tuple[dict[str, str], Path, subprocess.CompletedProcess[str]]:
    token = world.api("POST", "/workers/personal/install-tokens", json=body)
    assert token["command"] == f"curl -fsSL {world.stack.url}/install/{token['token']} | bash"
    script = world.http.get(f"/install/{token['token']}")
    assert script.status_code == 200 and script.headers["content-type"].startswith("text/x-shellscript")
    assert f"PUBLIC_URL='{world.stack.url}'" in script.text
    env, root = installer_host(world, name)
    (root / "install.sh").write_text(script.text)
    result = subprocess.run(["bash", str(root / "install.sh")], env=env, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    # The token was consumed by the run.
    assert world.http.get(f"/install/{token['token']}").status_code == 404
    return env, root, result


def run_start_wh(env: dict[str, str], root: Path, *args: str) -> list[str]:
    """Run the installed start-wh.sh against a fake apptainer whose instance exits at once with a stop marker."""
    fake_bin = Path(env["PATH"].split(":")[0])
    shutil.copy(FAKE_APPTAINER, fake_bin / "apptainer")
    start_env = {**env, "FAKE_STATE": str(root / "instances"), "FAKE_LIST_BEFORE_EXIT": "0",
                 "FAKE_STOP_REQUESTED": "1", "WH_SUPERVISE_INTERVAL": "0"}
    share = Path(env["HOME"]) / ".local" / "share" / "wh-worker"
    result = subprocess.run(["bash", str(share / "start-wh.sh"), str(share / "images" / "wh-worker.sif"), *args],
                            env=start_env, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    (start,) = [call[3:] for call in read_calls(Path(env["FAKE_LOG"])) if call[:3] == ["apptainer", "instance", "start"]]
    return start


def test_persistent_installer_consumes_the_real_bundle(world: World, stack: Stack) -> None:
    env, root, result = run_installer(world, {"kind": "persistent"}, "install-persistent")
    home = Path(env["HOME"])
    share = home / ".local" / "share" / "wh-worker"
    config = home / ".config" / "wh-worker"
    assert (share / "start-wh.sh").read_text() == (REPO / "worker" / "start-wh.sh").read_text()
    unit = home / ".config" / "systemd" / "user" / "wh-worker.service"
    assert unit.read_text() == (REPO / "worker" / "install" / "wh-worker.service.tmpl").read_text()
    worker = json.loads((config / "worker.json").read_text())
    assert worker["registration_url"] == stack.registration_url
    assert worker["login_server"] == "https://hs.wh.test"
    assert "tags" not in worker  # the tag is bound to the pre-auth key (Headscale >= 0.28)
    # Tailnet hostname is the server-generated label; the host name is only displayed.
    assert worker["worker_name"] == f"wh-personal-{worker['worker_id'].replace('-', '')[:8]}"
    # Personal persistent install defaults to also setting up the paired pool worker.
    assert stack.headscale.preauth_keys[-2].tags == ("tag:wh-personal-alice",)
    assert stack.headscale.preauth_keys[-1].tags == ("tag:wh-pool-alice",)
    assert not stack.headscale.preauth_keys[-2].ephemeral
    assert not stack.headscale.preauth_keys[-1].ephemeral
    assert "tag:wh-personal-alice" in stack.headscale.tags  # ensured at redeem
    assert "tag:wh-pool-alice" in stack.headscale.tags  # ensured at redeem
    assert (config / "authkey").read_text().strip() == f"hskey-{len(stack.headscale.preauth_keys) - 1}"
    pool_config = home / ".config" / "wh-worker-pool"
    pool_worker = json.loads((pool_config / "worker.json").read_text())
    assert pool_worker["pool"] is True
    assert pool_worker["worker_name"] == f"wh-pool-{pool_worker['worker_id'].replace('-', '')[:8]}"
    assert (pool_config / "authkey").read_text().strip() == f"hskey-{len(stack.headscale.preauth_keys)}"
    assert (pool_config / "storages.json").is_symlink()
    pool_unit = home / ".config" / "systemd" / "user" / "wh-worker-pool.service"
    assert pool_unit.exists() and "MemoryMax=" in pool_unit.read_text()
    assert (share / "wh-pool-watch.py").exists()
    assert "datasets" in result.stderr  # required storage listed
    calls = read_calls(root / "calls.jsonl")
    assert ["apptainer", "pull", "--force", str(share / "images" / "wh-worker.sif.tmp"), IMAGE] in calls
    assert ["apptainer", "inspect", "--startscript", str(share / "images" / "wh-worker.sif.tmp")] in calls
    assert ["systemctl", "--user", "restart", "wh-worker.service"] in calls
    assert calls[-1] == ["systemctl", "--user", "restart", "wh-worker-pool.service"]


    start = run_start_wh(env, root)
    container_env = env_file(Path(start[start.index("--env-file") + 1]))
    assert container_env["WH_REGISTRATION_URL"] == stack.registration_url
    assert container_env["WH_WORKER_ID"] == worker["worker_id"]
    assert container_env["WH_WORKER_NAME"] == worker["worker_name"]
    assert start[-1] == worker["worker_name"]
    assert not any("TAGS" in key for key in container_env)
    assert container_env["WH_LOGIN_SERVER"] == "https://hs.wh.test"
    assert f"{config / 'authkey'}:/etc/wh/authkey:ro" in start


def test_ephemeral_installer_consumes_the_real_bundle(world: World, stack: Stack) -> None:
    lease_spec = {"name": "e2e-local", "launcher": "local", "gpu_count": 0, "walltime_seconds": 900}
    env, root, _ = run_installer(world, {"kind": "ephemeral", "lease": lease_spec}, "install-ephemeral")
    share = Path(env["HOME"]) / ".local" / "share" / "wh-worker"
    (run,) = [call[1:] for call in read_calls(root / "calls.jsonl") if call[0] == "systemd-run"]
    lease_dir = Path(run[-1]).parent
    lease_id = lease_dir.name
    assert run[:5] == ["--user", "--collect", "--unit", f"wh-ephemeral-{lease_id}", "--property=RuntimeMaxSec=900"]
    settings = json.loads((lease_dir / "settings.json").read_text())
    lease = world.api("GET", f"/leases/{lease_id}")
    assert lease["state"] == "reserved" and lease["spec"]["launcher"] == "local"
    assert settings["worker_id"] == lease["worker_id"]
    assert settings["registration_url"] == stack.registration_url
    assert stack.headscale.preauth_keys[-1].ephemeral
    assert stack.headscale.preauth_keys[-1].tags == ("tag:wh-ephemeral",)
    assert "ts_tags" not in settings
    assert "tag:wh-ephemeral" in stack.headscale.tags  # ensured at redeem

    start = run_start_wh(env, root, "--lease", str(lease_dir / "settings.json"))
    container_env = env_file(Path(start[start.index("--env-file") + 1]))
    assert container_env["WH_WORKER_ID"] == lease["worker_id"]
    assert settings["worker_name"] == f"wh-ephemeral-{lease['worker_id'].replace('-', '')[:8]}"
    assert container_env["WH_WORKER_NAME"] == settings["worker_name"] == start[-1]
    assert container_env["WH_LEASE_ID"] == lease_id
    assert not any("TAGS" in key for key in container_env)
    assert f"{lease_dir / 'lease.token'}:/etc/wh/lease.token:ro" in start
    assert (share / "start-wh.sh").exists()
