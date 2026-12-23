"""Jobs, dispatch, reconciliation, idle handoff, queue reorder, usage (CONTRACTS §4.4, §6)."""

from __future__ import annotations

import json
import subprocess
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from conftest import Identities, bearer, launched
from wh_server.auth.principal import Principal
from wh_server.database import Row
from wh_server.deps import Deps
from wh_server.repos import events as events_repo
from wh_server.repos import groups as groups_repo
from wh_server.repos import jobs as jobs_repo
from wh_server.repos import workers as workers_repo
from wh_server.services import jobs as jobs_service
from wh_server.services import reconcile, runner_staging
from wh_server.services import usage as usage_service
from wh_server.services import workers as workers_service
from wh_server.ports import TransportResult, WorkerRecord
from wh_server.testing.fakes import FakeClock, FakeWorkerTransport

HARNESS = "/home/wh/.wh"
RUNNER_SOURCE = b"#!/usr/bin/env python3\nprint('fake runner')\n"
JOBS = "/api/v1/jobs"

@pytest.fixture(autouse=True)
def runner_asset(deps: Deps) -> None:
    path = deps.config.assets_dir / "runner" / "wh_runner.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(RUNNER_SOURCE)

def gpu(index: int, *, util: float | None = 0.0, procs: int | None = 0, valid: bool = True,
        busy: bool | None = False) -> dict[str, Any]:
    return {
        "index": index, "uuid": f"GPU-{index}", "name": "A100", "memory_total_mb": 81920,
        "memory_used_mb": 10, "utilization_percent": util, "busy": busy if valid else None,
        "workload_process_count": procs, "display_only": False, "activity_valid": valid,
    }

async def add_worker(
    deps: Deps, *, group_id: str, kind: str = "shared", owner: str | None = None, gpus: int = 0,
    status: str = "online", name: str = "gpu1",
) -> str:
    worker_id = str(uuid.uuid4())
    now = deps.clock()
    async with deps.db.transaction() as tx:
        await workers_repo.insert_worker(
            tx, worker_id=worker_id, name=name, kind=kind, group_id=group_id, owner_user_id=owner, now=now
        )
        await workers_repo.record_registration(tx, worker_id, fields={
            "tailnet_dns_name": f"{name}.wh.test", "ssh_user": "wh", "harness_dir": HARNESS,
            "status": status, "gpus": [gpu(i) for i in range(gpus)],
        }, now=now)
    return worker_id

async def set_gpus(deps: Deps, worker_id: str, gpus: list[dict[str, Any]]) -> None:
    async with deps.db.transaction() as tx:
        await workers_repo.record_registration(tx, worker_id, fields={"gpus": gpus}, now=deps.clock())

def runner_prefix(deps: Deps, command: str, job_id: str | None = None) -> str:
    runner = runner_staging.load_runner(deps)
    prefix = f"python3 {HARNESS}/bin/{runner.filename} {command}"
    return f"{prefix} {HARNESS}/jobs/{job_id}" if job_id else prefix

def script_runner(deps: Deps, command: str, view: dict[str, Any], job_id: str | None = None) -> None:
    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    transport.script(runner_prefix(deps, command, job_id), stdout=json.dumps(view))

RUNNING = {"state": "running", "runtime": {"pid": 10, "pgid": 11, "boot_id": "b",
                                           "runner_version": "1"}}

def finished(exit_code: int | None, stop_reason: str | None = None) -> dict[str, Any]:
    return {"state": "finished", "result": {
        "exit_code": exit_code, "signal": None, "finished_at": None, "boot_id": "b",
        "descendants_exited": True, "stop_reason": stop_reason,
    }}

def principal(user: Row, *, is_admin: bool = False) -> Principal:
    return Principal(
        user_id=user["id"], username=user["username"], display_name=user["display_name"],
        is_admin=is_admin or bool(user["is_admin"]), credential_kind="api_key", actor_id=f"api_key:{user['id']}",
    )

async def shared_group(deps: Deps) -> str:
    group = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    assert group is not None
    return group["id"]

async def join_shared(deps: Deps, user: Row) -> None:
    async with deps.db.transaction() as tx:
        await groups_repo.add_member(tx, await shared_group(deps), user["id"])

async def submit(deps: Deps, user: Row, worker_id: str, **fields: Any) -> dict[str, Any]:
    body = {"worker_id": worker_id, "name": "train", "command": "python train.py", **fields}
    view, _ = await jobs_service.submit_job(deps, principal(user), jobs_service.JobCreate(**body))
    return view

async def events_of(deps: Deps, user: Row) -> list[Row]:
    return await events_repo.list_events(deps.db, user_id=user["id"], after=0, recipient=None)

@pytest.fixture
async def setup(deps: Deps, identities: Identities) -> dict[str, Any]:
    admin = await identities.admin()
    alice = await identities.user("alice")
    bob = await identities.user("bob")
    await join_shared(deps, alice)
    await join_shared(deps, bob)
    return {"admin": admin, "alice": alice, "bob": bob, "shared": await shared_group(deps)}

# ── Submission ────────────────────────────────────────────────────────

async def test_cpu_job_launches_immediately(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any]
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    _, token = await identities.api_key(setup["alice"])
    script_runner(deps, "launch", RUNNING)
    response = await control.post(JOBS, headers=bearer(token), json={
        "worker_id": worker, "name": "prep", "command": "echo hi", "cwd": "/data/x", "recipient": "sess-1",
    })
    assert response.status_code == 201, response.text
    job = response.json()
    assert job["state"] == "running" and job["gpu_indices"] == [] and job["owner"]["username"] == "alice"
    calls = deps.transport.calls  # type: ignore[attr-defined]
    staged = [c for c in calls if "base64 -d" in c.command]
    assert len(staged) == 1 and staged[0].stdin is not None
    writes = [c for c in calls if "python3 -c" in c.command]
    files = json.loads(writes[0].stdin)
    assert files["script.sh"]["content"] == "#!/bin/bash\ncd /data/x || exit 97\necho hi\n"
    env = json.loads(files["env.json"]["content"])
    assert env["CUDA_VISIBLE_DEVICES"] == "" and env["WH_JOB_ID"] == job["id"]
    assert calls[-1].command == f"{runner_prefix(deps, 'launch')} {HARNESS}/jobs/{job['id']}"
    (event,) = await events_of(deps, setup["alice"])
    assert event["type"] == "job_started" and event["recipient"] == "sess-1"

    # second job on the same worker does not re-stage the runner
    await submit(deps, setup["alice"], worker)
    assert len([c for c in deps.transport.calls if "base64 -d" in c.command]) == 1  # type: ignore[attr-defined]

async def test_cpu_launch_failure_fails_job(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", {"state": "launch_failed", "launch_error": {"error": "boom", "at": 1}})
    job = await submit(deps, setup["alice"], worker)
    assert job["state"] == "failed"
    assert [e["type"] for e in await events_of(deps, setup["alice"])] == ["job_failed"]

async def test_runner_restaged_when_missing(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    await submit(deps, setup["alice"], worker)
    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    transport.script(runner_prefix(deps, "probe"), exit_code=2,
                     stderr="python3: can't open file '/home/wh/.wh/bin/x.py'")
    record = await workers_service.get_worker_record(deps.db, worker)
    before = len([c for c in transport.calls if "base64 -d" in c.command])
    await runner_staging.run_runner(deps, record, ["probe", "/x"])
    assert len([c for c in transport.calls if "base64 -d" in c.command]) == before + 1

async def test_invisible_worker_is_404(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any]
) -> None:
    carol = await identities.user("carol")
    worker = await add_worker(deps, group_id=setup["shared"])
    _, token = await identities.api_key(carol)
    response = await control.post(JOBS, headers=bearer(token), json={
        "worker_id": worker, "name": "x", "command": "true",
    })
    assert response.status_code == 404 and response.json()["detail"]["code"] == "NOT_FOUND"
    job = await submit(deps, setup["alice"], worker, gpu_count=1)
    assert (await control.get(f"{JOBS}/{job['id']}", headers=bearer(token))).status_code == 404

async def test_submission_key_replay_and_conflict(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any]
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    _, token = await identities.api_key(setup["alice"])
    body = {"worker_id": worker, "name": "a", "command": "run", "gpu_count": 1, "submission_key": "k1"}
    first = await control.post(JOBS, headers=bearer(token), json=body)
    second = await control.post(JOBS, headers=bearer(token), json=body)
    assert first.status_code == 201 and second.status_code == 200
    assert second.json()["id"] == first.json()["id"]
    conflict = await control.post(JOBS, headers=bearer(token), json={**body, "command": "other"})
    assert conflict.status_code == 409 and conflict.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
    # another owner may use the same key
    bob = await submit(deps, setup["bob"], worker, gpu_count=1, submission_key="k1")
    assert bob["id"] != first.json()["id"]

# ── GPU FIFO ──────────────────────────────────────────────────────────

async def test_gpu_fifo_head_of_line_blocking_and_indices(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=2)
    script_runner(deps, "launch", RUNNING)
    a = await submit(deps, setup["alice"], worker, gpu_count=1)
    assert a["state"] == "running" and a["gpu_indices"] == [0]
    b = await submit(deps, setup["bob"], worker, gpu_count=2)
    c = await submit(deps, setup["alice"], worker, gpu_count=1)
    assert b["state"] == "queued" and b["queue_position"] == 1
    assert c["state"] == "queued" and c["queue_position"] == 2  # blocked although GPU 1 is free

    writes = [c for c in deps.transport.calls if "python3 -c" in c.command]  # type: ignore[attr-defined]
    env = json.loads(json.loads(writes[0].stdin)["env.json"]["content"])
    assert env["CUDA_VISIBLE_DEVICES"] == "GPU-0"  # device UUIDs, never ordinals

    script_runner(deps, "probe", finished(0), a["id"])
    await reconcile.reconcile_once(deps)
    await launched(deps)
    b_row = await jobs_repo.get_job(deps.db, b["id"])
    c_row = await jobs_repo.get_job(deps.db, c["id"])
    assert b_row["state"] == "running" and b_row["gpu_indices"] == [0, 1]
    assert c_row["state"] == "queued" and c_row["queue_position"] == 1

async def test_gpu_job_on_offline_worker_waits(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1, status="offline")
    job = await submit(deps, setup["alice"], worker, gpu_count=1)
    assert job["state"] == "queued"
    assert deps.transport.calls == []  # type: ignore[attr-defined]

# ── Stop ──────────────────────────────────────────────────────────────

async def test_stop_queued_job(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any]
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=0)
    job = await submit(deps, setup["alice"], worker, gpu_count=1)
    _, bob_token = await identities.api_key(setup["bob"])
    assert (await control.post(f"{JOBS}/{job['id']}/stop", headers=bearer(bob_token), json={})).status_code == 404
    _, token = await identities.api_key(setup["alice"])
    response = await control.post(f"{JOBS}/{job['id']}/stop", headers=bearer(token), json={"reason": "nope"})
    assert response.status_code == 200
    assert response.json()["state"] == "stopped" and response.json()["stop_reason"] == "nope"
    assert not any("stop" in c.command for c in deps.transport.calls)  # type: ignore[attr-defined]
    assert [e["type"] for e in await events_of(deps, setup["alice"])] == ["job_stopped"]

async def test_stop_running_job_calls_runner(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    script_runner(deps, "stop", finished(None, "user_requested"), job["id"])
    view = await jobs_service.stop_job(deps, principal(setup["alice"]), job["id"], None)
    stop_calls = [c.command for c in deps.transport.calls if " stop " in c.command]  # type: ignore[attr-defined]
    assert stop_calls == [f"{runner_prefix(deps, 'stop', job['id'])} --reason user_requested --grace 30"]
    assert view["state"] == "stopped" and view["stop_reason"] == "user_requested"
    assert [e["type"] for e in await events_of(deps, setup["alice"])] == ["job_started", "job_stopped"]
    # terminal jobs are returned unchanged
    again = await jobs_service.stop_job(deps, principal(setup["alice"]), job["id"], "x")
    assert again["state"] == "stopped" and again["stop_reason"] == "user_requested"

async def test_update_only_queued(deps: Deps, control: httpx.AsyncClient, identities: Identities,
                                  setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=0)
    job = await submit(deps, setup["alice"], worker, gpu_count=1)
    _, token = await identities.api_key(setup["alice"])
    response = await control.patch(f"{JOBS}/{job['id']}", headers=bearer(token),
                                   json={"name": "renamed", "expected_seconds": 60})
    assert response.status_code == 200 and response.json()["name"] == "renamed"
    await jobs_service.stop_job(deps, principal(setup["alice"]), job["id"], None)
    response = await control.patch(f"{JOBS}/{job['id']}", headers=bearer(token), json={"name": "x"})
    assert response.status_code == 409

async def test_list_jobs_own_and_admin_all(deps: Deps, control: httpx.AsyncClient, identities: Identities,
                                           setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=0)
    await submit(deps, setup["alice"], worker, gpu_count=1)
    await submit(deps, setup["bob"], worker, gpu_count=1)
    _, token = await identities.api_key(setup["alice"])
    own = (await control.get(JOBS, headers=bearer(token), params={"all": "true"})).json()
    assert [j["owner"]["username"] for j in own] == ["alice"]
    _, admin_token = await identities.api_key(setup["admin"])
    everything = (await control.get(JOBS, headers=bearer(admin_token), params={"all": "true"})).json()
    assert sorted(j["owner"]["username"] for j in everything) == ["alice", "bob"]

def shell_log(deps: Deps, job_id: str, tmp_path: Path) -> Path:
    """Run log reads of the job in a real shell against the returned local file."""
    log = tmp_path / "output.log"
    remote = f"{HARNESS}/jobs/{job_id}/output.log"
    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    original = transport.run

    async def run(record: Any, command: str, **kwargs: Any) -> Any:
        if remote not in command:
            return await original(record, command, **kwargs)
        done = subprocess.run(["bash", "-c", command.replace(remote, str(log))], capture_output=True, check=False)
        return TransportResult(exit_code=done.returncode, stdout=done.stdout.decode(errors="replace"),
                               stderr=done.stderr.decode(errors="replace"))

    transport.run = run  # type: ignore[method-assign]
    return log


async def test_logs_tail(deps: Deps, control: httpx.AsyncClient, identities: Identities,
                         setup: dict[str, Any], tmp_path: Path) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    log = shell_log(deps, job["id"], tmp_path)
    _, token = await identities.api_key(setup["alice"])
    url = f"{JOBS}/{job['id']}/logs"

    async def read(**params: int) -> dict[str, Any]:
        response = await control.get(url, headers=bearer(token), params=params)
        assert response.status_code == 200, response.text
        return response.json()

    assert await read() == {"lines": [], "truncated": False, "next_offset": 0}  # no log yet
    log.write_bytes(b"line1\nline2\n\n10%\r50%\r100%\r\nl\xc3\xb6ss\x0b1\n")
    assert await read(tail=2) == {"lines": ["100%", "löss\x0b1"], "truncated": True, "next_offset": 35}
    assert await read() == {
        "lines": ["line1", "line2", "", "100%", "löss\x0b1"], "truncated": False, "next_offset": 35,
    }
    both = await control.get(url, headers=bearer(token), params={"tail": 2, "after": 0})
    assert both.status_code == 422
    assert (await control.get(url, headers=bearer(token), params={"after": -1})).status_code == 422

    # The unterminated line of a running job is shown, and read whole from next_offset later.
    log.write_bytes(b"a\n5%\r7")
    assert await read() == {"lines": ["a", "7"], "truncated": False, "next_offset": 2}
    log.write_bytes(b"a\n5%\r70%\n")
    assert await read(after=2) == {"lines": ["70%"], "truncated": False, "next_offset": 9}

    # At most 1 MiB is read; the line cut by that limit is left out.
    limit = runner_staging.LOG_TAIL_BYTES
    log.write_bytes("ö".encode() * limit + b"\r\nend\n")
    assert await read() == {"lines": ["end"], "truncated": True, "next_offset": 2 * limit + 6}
    log.write_bytes("ö".encode() * limit + b"x")  # one endless line, cut inside a character
    page = await read()
    assert page["lines"] == ["ö" * (limit // 2 - 1) + "x"] and page["truncated"] is True


async def test_failed_tail_does_not_skip_output(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    deps.transport.script("if [ -f", exit_code=255, stdout="500\n")  # type: ignore[attr-defined]
    page = await jobs_service.job_logs(deps, principal(setup["alice"]), job["id"], tail=200, after=None)
    assert page == {"lines": [], "truncated": False, "next_offset": 0}


async def test_logs_after_returns_every_line_once(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any], tmp_path: Path
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    log = shell_log(deps, job["id"], tmp_path)
    _, token = await identities.api_key(setup["alice"])

    async def read_all(offset: int) -> tuple[list[str], int]:
        lines: list[str] = []
        while True:
            page = (await control.get(f"{JOBS}/{job['id']}/logs", headers=bearer(token),
                                      params={"after": offset})).json()
            assert page["next_offset"] > offset or not page["truncated"]
            lines += page["lines"]
            offset = page["next_offset"]
            if not page["truncated"]:
                return lines, offset

    expected = [f"zeile {i} äöü€😀" for i in range(6000)]
    data = "".join(f"{line}\n" for line in expected).encode()
    assert len(data) > 2 * runner_staging.LOG_CHUNK_BYTES
    log.write_bytes(data + b"par")
    first, offset = await read_all(0)
    assert first == expected and offset == len(data)  # the partial line is held back
    assert await read_all(offset) == ([], offset)
    log.write_bytes(data + b"partial\nlast")
    second, offset = await read_all(offset)
    assert second == ["partial"]

    script_runner(deps, "probe", finished(0), job["id"])
    await reconcile.reconcile_once(deps)
    assert await read_all(offset) == (["last"], offset + 4)
    assert await read_all(offset + 4) == ([], offset + 4)

    # A line longer than a chunk arrives in pieces cut between characters.
    long_line = "x" + "€" * 50_000
    log.write_bytes(long_line.encode() + b"\nnext\n")
    pieces, offset = await read_all(0)
    assert "".join(pieces[:-1]) == long_line and pieces[-1] == "next"
    assert offset == len(long_line.encode()) + 6


async def test_job_id_prefixes(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any]
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=0)
    ids = {
        "a1": "abcdef01-0000-4000-8000-000000000001",
        "a2": "abcdef01-0000-4000-8000-000000000002",
        "b1": "abcdef01-1111-4000-8000-000000000003",
        "b2": "12345678-0000-4000-8000-000000000004",
    }
    for key, job_id in ids.items():
        job = await submit(deps, setup["alice" if key[0] == "a" else "bob"], worker, gpu_count=1)
        await deps.db.execute("UPDATE jobs SET id=? WHERE id=?", (job_id, job["id"]))
    tokens = {name: (await identities.api_key(setup[name]))[1] for name in ("alice", "bob", "admin")}

    async def get(name: str, ref: str) -> tuple[int, str]:
        response = await control.get(f"{JOBS}/{ref}", headers=bearer(tokens[name]))
        body = response.json()
        return response.status_code, body["id"] if response.status_code == 200 else body["detail"]["code"]

    assert await get("alice", "abcdef01") == (409, "AMBIGUOUS_JOB_ID")
    assert await get("alice", ids["a1"]) == (200, ids["a1"])
    # Other users' jobs neither match nor make a prefix ambiguous.
    assert await get("bob", "abcdef01") == (200, ids["b1"])
    assert await get("alice", "12345678") == (404, "NOT_FOUND")
    assert await get("alice", ids["b1"][:35]) == (404, "NOT_FOUND")
    assert await get("alice", ids["b1"]) == (404, "NOT_FOUND")
    assert await get("admin", "12345678") == (200, ids["b2"])
    assert await get("admin", "abcdef01") == (409, "AMBIGUOUS_JOB_ID")
    assert await get("bob", "1234567") == (404, "NOT_FOUND")  # too short

    headers = bearer(tokens["bob"])
    edited = await control.patch(f"{JOBS}/12345678", headers=headers, json={"name": "renamed"})
    assert edited.status_code == 200 and edited.json()["name"] == "renamed"
    assert (await control.get(f"{JOBS}/12345678/logs", headers=headers)).status_code == 200
    stopped = await control.post(f"{JOBS}/12345678/stop", headers=headers)
    assert stopped.status_code == 200 and stopped.json()["id"] == ids["b2"]
    stream = await control.get(f"{JOBS}/12345678/logs/stream", headers=headers)
    assert stream.text == "event: end\ndata: stopped\n\n"

async def test_log_stream_emits_lines_until_finished(deps: Deps, control: httpx.AsyncClient,
                                                     identities: Identities, setup: dict[str, Any]) -> None:
    import base64

    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    script_runner(deps, "probe", finished(0), job["id"])
    await reconcile.reconcile_once(deps)
    deps.transport.script("if [ -f", stdout=base64.b64encode(b"a\n1%\r9%\r\n").decode())  # type: ignore[attr-defined]
    _, token = await identities.api_key(setup["alice"])
    response = await control.get(f"{JOBS}/{job['id']}/logs/stream", headers=bearer(token))
    assert response.text == "event: log\nid: 2\ndata: a\n\nevent: log\nid: 9\ndata: 9%\n\nevent: end\ndata: finished\n\n"

# ── Reconcile ─────────────────────────────────────────────────────────

@pytest.mark.parametrize(
    ("probe", "state", "event"),
    [
        (finished(0), "finished", "job_finished"),
        (finished(3), "failed", "job_failed"),
        (finished(None, "gpu_idle_timeout"), "stopped", "job_stopped"),
        ({"state": "lost", "runtime": RUNNING["runtime"]}, "failed", "job_failed"),
    ],
)
async def test_reconcile_transitions(
    deps: Deps, setup: dict[str, Any], probe: dict[str, Any], state: str, event: str
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker, gpu_count=1, recipient="r1")
    script_runner(deps, "probe", probe, job["id"])
    await reconcile.reconcile_once(deps)
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row["state"] == state
    events = await events_of(deps, setup["alice"])
    if probe["state"] == "lost":
        reason = "runner supervisor is gone without a result"
        assert row["failure_reason"] == reason and row["finished_at"] == deps.clock()
        details = json.loads(events[-1]["details"])
        assert details["error"] == details["failure_reason"] == reason
    elif state == "failed":
        assert row["exit_code"] == 3
    assert [e["type"] for e in events] == ["job_started", event]
    assert events[-1]["recipient"] == "r1" and events[-1]["job_id"] == job["id"]
    assert await jobs_repo.allocated_gpus(deps.db, worker) == {}
    # idempotent: a second pass does not emit again
    await reconcile.reconcile_once(deps)
    assert len(await events_of(deps, setup["alice"])) == 2

async def test_process_gone_after_stop_request_is_stopped(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    await jobs_service.stop_job(deps, principal(setup["alice"]), job["id"], None)
    script_runner(deps, "probe", {"state": "lost", "runtime": RUNNING["runtime"]}, job["id"])
    await reconcile.reconcile_once(deps)
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row["state"] == "stopped" and row["stop_reason"] == "user_requested"
    assert row["failure_reason"] == "runner supervisor is gone without a result"
    assert (await events_of(deps, setup["alice"]))[-1]["type"] == "job_stopped"


@pytest.mark.parametrize(("probe", "state"), [(RUNNING, "running"), (finished(0), "finished")])
async def test_offline_worker_keeps_jobs_until_it_returns(
    deps: Deps, clock: FakeClock, setup: dict[str, Any], probe: dict[str, Any], state: str
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    script_runner(deps, "launch", RUNNING)
    alice = principal(setup["alice"])
    job = await submit(deps, setup["alice"], worker, gpu_count=1)
    queued = await submit(deps, setup["bob"], worker, gpu_count=1)
    assert job["worker_offline_since"] is None
    last_heartbeat = clock()
    clock.advance(3600)
    async with deps.db.transaction() as tx:
        await workers_service.mark_stale_workers_offline(tx, now=clock())
    script_runner(deps, "probe", probe, job["id"])
    await reconcile.reconcile_once(deps)
    view = await jobs_service.get_job(deps, alice, job["id"])
    assert view["state"] == "running" and view["worker_offline_since"] == last_heartbeat
    assert await jobs_repo.allocated_gpus(deps.db, worker) == {0: job["id"]}
    waiting = await jobs_service.get_job(deps, principal(setup["bob"]), queued["id"])
    assert waiting["state"] == "queued" and waiting["worker_offline_since"] is None

    async with deps.db.transaction() as tx:
        await workers_repo.record_registration(tx, worker, fields={"status": "online"}, now=clock())
    await reconcile.reconcile_once(deps)
    view = await jobs_service.get_job(deps, alice, job["id"])
    assert view["state"] == state and view["worker_offline_since"] is None


@pytest.mark.parametrize(("lease_state", "state"), [("ready", "running"), ("ended", "failed")])
async def test_offline_lease_worker_ends_jobs_only_with_its_lease(
    deps: Deps, setup: dict[str, Any], lease_state: str, state: str
) -> None:
    alice = setup["alice"]
    personal = await groups_repo.get_personal_group(deps.db, alice["id"])
    worker = await add_worker(deps, group_id=personal["id"], kind="ephemeral", owner=alice["id"], gpus=1)
    now = deps.clock()
    await deps.db.execute(
        """INSERT INTO leases (id, worker_id, owner_user_id, launcher, request_id, spec, token_hash,
                               state, created_at, updated_at, expires_at)
           VALUES ('l1', ?, ?, 'local', 'r', '{}', 'h', ?, ?, ?, ?)""",
        (worker, alice["id"], lease_state, now, now, now + 3600),
    )
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, alice, worker, gpu_count=1)
    await deps.db.execute("UPDATE workers SET status='offline' WHERE id=?", (worker,))
    await reconcile.reconcile_once(deps)
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row["state"] == state
    assert row["failure_reason"] == (None if state == "running" else "the allocation ended")
    assert len(await jobs_repo.allocated_gpus(deps.db, worker)) == (1 if state == "running" else 0)

# ── Leases' waiting jobs ──────────────────────────────────────────────

async def test_waiting_jobs_dispatch_on_worker_online(deps: Deps, setup: dict[str, Any]) -> None:
    alice = setup["alice"]
    personal = await groups_repo.get_personal_group(deps.db, alice["id"])
    worker = await add_worker(deps, group_id=personal["id"], kind="ephemeral", owner=alice["id"],
                              gpus=1, status="offline")
    lease_id = str(uuid.uuid4())
    now = deps.clock()
    async with deps.db.transaction() as tx:
        await tx.execute(
            """INSERT INTO leases (id, worker_id, owner_user_id, launcher, request_id, spec, token_hash,
                                   state, created_at, updated_at, expires_at)
               VALUES (?, ?, ?, 'local', 'r', '{}', 'h', 'reserved', ?, ?, ?)""",
            (lease_id, worker, alice["id"], now, now, now + 3600),
        )
        cpu_job = await jobs_service.create_waiting_job(
            tx, owner_user_id=alice["id"], actor_id="api_key:x", worker_id=worker, lease_id=lease_id,
            spec={"name": "cpu", "command": "true", "gpu_count": 0}, now=now)
        gpu_job = await jobs_service.create_waiting_job(
            tx, owner_user_id=alice["id"], actor_id="api_key:x", worker_id=worker, lease_id=lease_id,
            spec={"name": "gpu", "command": "true", "gpu_count": 1, "expected_seconds": 60}, now=now)
    script_runner(deps, "launch", RUNNING)
    await jobs_service.on_worker_online(deps, worker)
    assert (await jobs_repo.get_job(deps.db, cpu_job))["state"] == "waiting_for_worker"
    await deps.db.execute("UPDATE workers SET status='online' WHERE id=?", (worker,))
    await jobs_service.on_worker_online(deps, worker)
    await launched(deps)
    cpu = await jobs_repo.get_job(deps.db, cpu_job)
    gpu_row = await jobs_repo.get_job(deps.db, gpu_job)
    assert cpu["state"] == "running" and cpu["lease_id"] == lease_id
    assert gpu_row["state"] == "running" and gpu_row["gpu_indices"] == [0]

async def test_stop_jobs_on_worker(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    script_runner(deps, "launch", RUNNING)
    running = await submit(deps, setup["alice"], worker, gpu_count=1)
    queued = await submit(deps, setup["bob"], worker, gpu_count=1)
    script_runner(deps, "stop", finished(None, "lease_ended"))
    await jobs_service.stop_jobs_on_worker(deps, worker, "lease_ended")
    assert (await jobs_repo.get_job(deps.db, running["id"]))["state"] == "stopped"
    assert (await jobs_repo.get_job(deps.db, queued["id"]))["state"] == "stopped"

# ── GPU idle handoff ──────────────────────────────────────────────────

async def _idle_setup(deps: Deps, setup: dict[str, Any], *, kind: str) -> tuple[str, dict[str, Any]]:
    alice = setup["alice"]
    if kind == "shared":
        worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    else:
        personal = await groups_repo.get_personal_group(deps.db, alice["id"])
        worker = await add_worker(deps, group_id=personal["id"], kind=kind, owner=alice["id"], gpus=1)
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, alice, worker, gpu_count=1)
    script_runner(deps, "probe", RUNNING, job["id"])
    script_runner(deps, "stop", finished(None, "gpu_idle_timeout"), job["id"])
    return worker, job

async def test_idle_handoff_requires_waiting_gpu_work(deps: Deps, clock: FakeClock, setup: dict[str, Any]) -> None:
    worker, job = await _idle_setup(deps, setup, kind="shared")
    await reconcile.reconcile_once(deps)
    clock.advance(700)
    await reconcile.reconcile_once(deps)
    assert (await jobs_repo.get_job(deps.db, job["id"]))["state"] == "running"  # nobody waits

    waiting = await submit(deps, setup["bob"], worker, gpu_count=1)
    await reconcile.reconcile_once(deps)
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row["state"] == "stopped" and row["stop_reason"] == "gpu_idle_timeout"
    await launched(deps)
    assert (await jobs_repo.get_job(deps.db, waiting["id"]))["state"] == "running"

async def test_outage_does_not_count_as_idle_time(deps: Deps, clock: FakeClock, setup: dict[str, Any]) -> None:
    worker, job = await _idle_setup(deps, setup, kind="shared")
    await submit(deps, setup["bob"], worker, gpu_count=1)
    await reconcile.reconcile_once(deps)
    clock.advance(3600)
    await deps.db.execute("UPDATE workers SET status='offline' WHERE id=?", (worker,))
    await reconcile.reconcile_once(deps)
    await deps.db.execute("UPDATE workers SET status='online' WHERE id=?", (worker,))
    await reconcile.reconcile_once(deps)
    assert (await jobs_repo.get_job(deps.db, job["id"]))["state"] == "running"
    clock.advance(600)
    await reconcile.reconcile_once(deps)
    assert (await jobs_repo.get_job(deps.db, job["id"]))["state"] == "stopped"


async def test_idle_timer_resets_on_activity(deps: Deps, clock: FakeClock, setup: dict[str, Any]) -> None:
    worker, job = await _idle_setup(deps, setup, kind="shared")
    await submit(deps, setup["bob"], worker, gpu_count=1)
    await reconcile.reconcile_once(deps)
    clock.advance(400)
    await set_gpus(deps, worker, [gpu(0, util=55.0, procs=1)])
    await reconcile.reconcile_once(deps)
    await set_gpus(deps, worker, [gpu(0)])
    await reconcile.reconcile_once(deps)
    clock.advance(400)
    await reconcile.reconcile_once(deps)
    assert (await jobs_repo.get_job(deps.db, job["id"]))["state"] == "running"
    # invalid telemetry never counts as idle
    await set_gpus(deps, worker, [gpu(0, util=None, procs=None, valid=False)])
    clock.advance(1000)
    await reconcile.reconcile_once(deps)
    assert (await jobs_repo.get_job(deps.db, job["id"]))["state"] == "running"

@pytest.mark.parametrize("kind", ["personal", "ephemeral"])
async def test_no_idle_handoff_on_private_workers(
    deps: Deps, clock: FakeClock, setup: dict[str, Any], kind: str
) -> None:
    worker, job = await _idle_setup(deps, setup, kind=kind)
    await submit(deps, setup["alice"], worker, gpu_count=1)
    await reconcile.reconcile_once(deps)
    clock.advance(10_000)
    await reconcile.reconcile_once(deps)
    assert (await jobs_repo.get_job(deps.db, job["id"]))["state"] == "running"

# ── Queue board and reorder ───────────────────────────────────────────

async def _busy_queue(deps: Deps, setup: dict[str, Any]) -> tuple[str, dict[str, Any], dict[str, Any], dict[str, Any]]:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    script_runner(deps, "launch", RUNNING)
    run = await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=100)
    a = await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=300, name="a")
    b = await submit(deps, setup["bob"], worker, gpu_count=1, expected_seconds=50, name="b")
    return worker, run, a, b

async def test_queue_board_redacts_others(deps: Deps, control: httpx.AsyncClient, identities: Identities,
                                          setup: dict[str, Any]) -> None:
    worker, run, a, b = await _busy_queue(deps, setup)
    _, token = await identities.api_key(setup["bob"])
    board = (await control.get(f"/api/v1/workers/{worker}/queue", headers=bearer(token))).json()
    entries = {e["job_id"]: e for e in board["entries"]}
    assert entries[b["id"]]["mine"] and entries[b["id"]]["command"] == "python train.py"
    assert "command" not in entries[a["id"]] and not entries[a["id"]]["mine"]
    now = deps.clock()
    started = (await jobs_repo.get_job(deps.db, run["id"]))["started_at"]
    assert entries[a["id"]]["eta_start"] == started + 100 and entries[a["id"]]["position"] == 1
    assert entries[b["id"]]["eta_start"] == started + 400 and now <= started + 100
    carol = await identities.user("carol")
    _, carol_token = await identities.api_key(carol)
    assert (await control.get(f"/api/v1/workers/{worker}/queue", headers=bearer(carol_token))).status_code == 404

async def test_preview_commit_records_impacts(deps: Deps, control: httpx.AsyncClient, identities: Identities,
                                              setup: dict[str, Any]) -> None:
    worker, _, a, b = await _busy_queue(deps, setup)
    _, token = await identities.api_key(setup["bob"])
    url = f"/api/v1/workers/{worker}/queue"
    preview = (await control.post(f"{url}/preview", headers=bearer(token),
                                  json={"job_id": b["id"], "to_position": 1})).json()
    assert preview["from_position"] == 2 and preview["to_position"] == 1
    delays = {i["job_id"]: i["delay_seconds"] for i in preview["impacts"]}
    assert delays == {a["id"]: 50.0, b["id"]: -300.0}
    board = await control.post(f"{url}/commit", headers=bearer(token), json={"preview_id": preview["preview_id"]})
    assert board.status_code == 200, board.text
    assert [e["job_id"] for e in board.json()["entries"] if e["state"] == "queued"] == [b["id"], a["id"]]
    _, alice_token = await identities.api_key(setup["alice"])
    changes = (await control.get("/api/v1/queue/changes", headers=bearer(alice_token),
                                 params={"worker_id": worker})).json()
    assert len(changes) == 1 and changes[0]["actor"]["username"] == "bob"
    assert {i["job_id"]: i["delay_seconds"] for i in changes[0]["impacts"]} == delays
    again = await control.post(f"{url}/commit", headers=bearer(token), json={"preview_id": preview["preview_id"]})
    assert again.status_code == 409

async def test_preview_expiry_actor_and_revision(deps: Deps, clock: FakeClock, control: httpx.AsyncClient,
                                                 identities: Identities, setup: dict[str, Any]) -> None:
    worker, _, a, b = await _busy_queue(deps, setup)
    url = f"/api/v1/workers/{worker}/queue"
    _, bob_token = await identities.api_key(setup["bob"])
    _, alice_token = await identities.api_key(setup["alice"])
    _, bob_other_key = await identities.api_key(setup["bob"], label="second")

    async def preview() -> str:
        r = await control.post(f"{url}/preview", headers=bearer(bob_token), json={"job_id": b["id"], "to_position": 1})
        assert r.status_code == 200, r.text
        return r.json()["preview_id"]

    pid = await preview()
    wrong = await control.post(f"{url}/commit", headers=bearer(alice_token), json={"preview_id": pid})
    assert wrong.status_code == 403
    other_key = await control.post(f"{url}/commit", headers=bearer(bob_other_key), json={"preview_id": pid})
    assert other_key.status_code == 403  # bound to the actor (credential), not just the user

    clock.advance(61)
    expired = await control.post(f"{url}/commit", headers=bearer(bob_token), json={"preview_id": pid})
    assert expired.status_code == 409 and expired.json()["detail"]["code"] == "PREVIEW_EXPIRED"

    pid = await preview()
    await submit(deps, setup["alice"], worker, gpu_count=1)  # revision moves
    stale = await control.post(f"{url}/commit", headers=bearer(bob_token), json={"preview_id": pid})
    assert stale.status_code == 409 and stale.json()["detail"]["code"] == "QUEUE_CHANGED"

async def test_reorder_permission_on_personal_worker(deps: Deps, control: httpx.AsyncClient,
                                                     identities: Identities, setup: dict[str, Any]) -> None:
    alice = setup["alice"]
    personal = await groups_repo.get_personal_group(deps.db, alice["id"])
    worker = await add_worker(deps, group_id=personal["id"], kind="personal", owner=alice["id"], gpus=0)
    first = await submit(deps, alice, worker, gpu_count=1)
    second = await submit(deps, alice, worker, gpu_count=1)
    async with deps.db.transaction() as tx:  # bob joins alice's personal group (sees the worker)
        await groups_repo.add_member(tx, personal["id"], setup["bob"]["id"])
    _, bob_token = await identities.api_key(setup["bob"])
    url = f"/api/v1/workers/{worker}/queue/preview"
    denied = await control.post(url, headers=bearer(bob_token), json={"job_id": second["id"], "to_position": 1})
    assert denied.status_code == 403
    _, alice_token = await identities.api_key(alice)
    ok = await control.post(url, headers=bearer(alice_token), json={"job_id": second["id"], "to_position": 1})
    assert ok.status_code == 200, ok.text
    assert (ok.json()["job_id"], ok.json()["from_position"]) == (second["id"], 2)
    assert first["state"] == "queued"

# ── Usage ─────────────────────────────────────────────────────────────

def test_usage_math() -> None:
    rows = [
        {"owner_user_id": "u1", "owner_username": "alice", "worker_id": "w1", "worker_name": "gpu1",
         "group_id": "g", "gpu_count": 2, "state": "finished", "started_at": 100.0, "finished_at": 200.0},
        {"owner_user_id": "u1", "owner_username": "alice", "worker_id": "w1", "worker_name": "gpu1",
         "group_id": "g", "gpu_count": 0, "state": "running", "started_at": 900.0, "finished_at": None},
        {"owner_user_id": "u2", "owner_username": "bob", "worker_id": "w2", "worker_name": "gpu2",
         "group_id": "g", "gpu_count": 1, "state": "failed", "started_at": 0.0, "finished_at": 30.0},
    ]
    report = usage_service.summarize(rows, now=1000.0)
    alice = report["per_user"][0]
    assert alice["username"] == "alice" and alice["gpu_seconds"] == 200.0
    assert alice["cpu_job_seconds"] == 100.0 and alice["provisional"] and alice["running_jobs"] == 1
    assert report["per_user"][1]["gpu_seconds"] == 30.0
    assert [w["gpu_seconds"] for w in report["per_worker"]] == [200.0, 30.0]

async def test_usage_endpoint(deps: Deps, clock: FakeClock, control: httpx.AsyncClient,
                              identities: Identities, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=2)
    script_runner(deps, "launch", RUNNING)
    await submit(deps, setup["alice"], worker, gpu_count=2)
    clock.advance(50)
    _, token = await identities.api_key(setup["alice"])
    report = (await control.get("/api/v1/usage", headers=bearer(token))).json()
    assert report["per_user"][0]["gpu_seconds"] == 100.0
    assert report["per_worker"][0]["worker_id"] == worker

# ── Review fixes: ambiguous launches (R2) ─────────────────────────────

async def test_ambiguous_launch_keeps_gpu_claim_until_probe_proves_outcome(
    deps: Deps, setup: dict[str, Any]
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    transport.script(runner_prefix(deps, "launch"), exit_code=255, stderr="connection reset")  # no reply
    a = await submit(deps, setup["alice"], worker, gpu_count=1)
    assert a["state"] == "starting" and a["gpu_indices"] == [0]  # may be running: claim kept
    b = await submit(deps, setup["bob"], worker, gpu_count=1)
    assert b["state"] == "queued"  # GPU 0 is not handed out again

    transport.script(runner_prefix(deps, "probe", a["id"]), exit_code=255, stderr="timeout")
    await reconcile.reconcile_once(deps)  # an unanswered probe is no evidence either
    assert (await jobs_repo.get_job(deps.db, a["id"]))["state"] == "starting"
    assert (await jobs_repo.get_job(deps.db, b["id"]))["state"] == "queued"

    script_runner(deps, "probe", RUNNING, a["id"])  # reconciled by job id
    await reconcile.reconcile_once(deps)
    assert (await jobs_repo.get_job(deps.db, a["id"]))["state"] == "running"
    assert (await jobs_repo.get_job(deps.db, b["id"]))["state"] == "queued"

async def test_ambiguous_launch_fails_only_on_positive_evidence(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    script_runner(deps, "launch", {"error": "something odd"})
    a = await submit(deps, setup["alice"], worker, gpu_count=1)
    assert a["state"] == "starting"
    script_runner(deps, "probe", {"state": "launch_failed", "launch_error": {"error": "boom", "at": 1}}, a["id"])
    script_runner(deps, "launch", RUNNING)
    b = await submit(deps, setup["bob"], worker, gpu_count=1)
    assert b["state"] == "queued"
    await reconcile.reconcile_once(deps)
    await launched(deps)
    row = await jobs_repo.get_job(deps.db, a["id"])
    assert row["state"] == "failed" and row["failure_reason"] == "boom"
    assert (await jobs_repo.get_job(deps.db, b["id"]))["state"] == "running"  # GPU released only now

async def test_only_the_worker_itself_reports_write_errors(deps: Deps, tmp_path: Path) -> None:
    """The real commands in a real shell: a file is in the way of the directory."""
    worker = WorkerRecord(id="w", name="w", kind="shared", dns_name="w", ssh_user="wh", harness_dir=str(tmp_path))

    async def run(record: Any, command: str, *, stdin: bytes | None = None, timeout: float = 60) -> TransportResult:
        done = subprocess.run(["sh", "-c", command], input=stdin, capture_output=True, check=False)
        return TransportResult(exit_code=done.returncode, stdout="", stderr=done.stderr.decode())

    deps.transport.run = run  # type: ignore[method-assign]
    files = {"script.sh": ("true\n", 0o700)}
    assert isinstance(await runner_staging.ensure_runner(deps, worker), runner_staging.Runner)
    assert await runner_staging.write_job_dir(deps, worker, "a", files) is None
    assert (tmp_path / "jobs" / "a" / "script.sh").read_text() == "true\n"

    (tmp_path / "bin").rename(tmp_path / "old")
    for blocked in (tmp_path / "bin", tmp_path / "jobs" / "b"):
        blocked.write_text("")
    for error in (
        await runner_staging.ensure_runner(deps, worker, force=True),
        await runner_staging.write_job_dir(deps, worker, "b", files),
    ):
        assert isinstance(error, runner_staging.WriteError) and error.on_worker, error

async def test_cut_upload_never_replaces_the_runner(deps: Deps, tmp_path: Path) -> None:
    """The connection is lost during the upload, and the rest of the command still runs in a real shell."""
    worker = WorkerRecord(id="w", name="w", kind="shared", dns_name="w", ssh_user="wh", harness_dir=str(tmp_path))
    length: int | None = None

    async def run(record: Any, command: str, *, stdin: bytes | None = None, timeout: float = 60) -> TransportResult:
        assert stdin is not None
        done = subprocess.run(["sh", "-c", command], input=stdin[:length], capture_output=True, check=False)
        return TransportResult(exit_code=done.returncode, stdout="", stderr=done.stderr.decode())

    deps.transport.run = run  # type: ignore[method-assign]
    runner = await runner_staging.ensure_runner(deps, worker)
    assert isinstance(runner, runner_staging.Runner)
    length = 8  # still valid base64
    error = await runner_staging.ensure_runner(deps, worker, force=True)
    assert isinstance(error, runner_staging.WriteError) and not error.on_worker and "incomplete" in error.message
    assert [path.name for path in (tmp_path / "bin").iterdir()] == [runner.filename]
    assert (tmp_path / "bin" / runner.filename).read_bytes() == RUNNER_SOURCE

async def test_worker_that_cannot_store_the_runner_fails_the_job_at_once(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    deps.transport.script(  # type: ignore[attr-defined]
        "mkdir -p /home/wh/.wh/bin", exit_code=runner_staging.WRITE_ERROR_EXIT_CODE, stderr="disk full"
    )
    job = await submit(deps, setup["alice"], worker, gpu_count=1)
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row["state"] == "failed" and "staging the runner failed" in row["failure_reason"]

# ── Review fixes: one GPU eligibility rule (R3) ───────────────────────

async def test_dispatch_forecast_and_view_share_gpu_eligibility(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any]
) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=2)
    await set_gpus(deps, worker, [gpu(0, busy=True, procs=1), gpu(1, util=None, procs=None, valid=False)])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=60)
    assert job["state"] == "queued"  # externally busy and unknown-activity GPUs are never free

    _, token = await identities.api_key(setup["alice"])
    view = (await control.get(f"/api/v1/workers/{worker}", headers=bearer(token))).json()
    assert [g["usable"] for g in view["gpus"]] == [False, False]
    board = (await control.get(f"/api/v1/workers/{worker}/queue", headers=bearer(token))).json()
    entry = board["entries"][0]  # forecast agrees with dispatch: no GPU is free before the assumed release
    assert entry["eta_start"] == deps.clock() + 3600 and entry["eta_assumed"] is True

    await set_gpus(deps, worker, [gpu(0, busy=True, procs=1), gpu(1)])
    view = (await control.get(f"/api/v1/workers/{worker}", headers=bearer(token))).json()
    assert [g["usable"] for g in view["gpus"]] == [False, True]
    await reconcile.reconcile_once(deps)
    await launched(deps)
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row["state"] == "running" and row["gpu_indices"] == [1]
    view = (await control.get(f"/api/v1/workers/{worker}", headers=bearer(token))).json()
    assert view["gpus"][1]["usable"] is False and view["gpus"][1]["allocated_job_id"] == job["id"]

# ── Review fixes: CUDA UUID masks (R7) ────────────────────────────────

async def test_job_env_uses_reported_device_uuids(deps: Deps, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    await set_gpus(deps, worker, [{**gpu(3), "uuid": "GPU-8f1e"}, {**gpu(5), "uuid": "GPU-77aa"}])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker, gpu_count=2)
    assert job["gpu_indices"] == [3, 5]
    writes = [c for c in deps.transport.calls if "python3 -c" in c.command]  # type: ignore[attr-defined]
    env = json.loads(json.loads(writes[-1].stdin)["env.json"]["content"])
    assert env["CUDA_VISIBLE_DEVICES"] == "GPU-8f1e,GPU-77aa"

# ── Review fixes: runner staging (R5) ─────────────────────────────────

async def test_concurrent_first_launches_stage_runner_once(deps: Deps, setup: dict[str, Any]) -> None:
    import asyncio

    worker = await add_worker(deps, group_id=setup["shared"])
    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    original = transport.run

    async def slow_run(record: Any, command: str, **kwargs: Any) -> Any:
        await asyncio.sleep(0.01)
        return await original(record, command, **kwargs)

    transport.run = slow_run  # type: ignore[method-assign]
    record = await workers_service.get_worker_record(deps.db, worker)
    await asyncio.gather(*(runner_staging.run_runner(deps, record, ["probe", f"/x{i}"]) for i in range(3)))
    assert len([c for c in transport.calls if "base64 -d" in c.command]) == 1

    # forced re-uploads never share a temporary pathname
    await runner_staging.ensure_runner(deps, record, force=True)
    await runner_staging.ensure_runner(deps, record, force=True)
    stages = [c.command for c in transport.calls if "base64 -d" in c.command]
    temporaries = {command.split("base64 -d > ", 1)[1].split(" ", 1)[0] for command in stages}
    assert len(temporaries) == len(stages) == 3

# ── Review fixes: resumable log stream (R13) ──────────────────────────

def serve_log(deps: Deps, content: list[bytes]) -> None:
    """Answer log reads from ``content[0]`` honoring the requested byte offset."""
    import base64
    import re

    transport: FakeWorkerTransport = deps.transport  # type: ignore[assignment]
    original = transport.run

    async def run(record: Any, command: str, **kwargs: Any) -> Any:
        match = re.search(r"tail -c \+(\d+) .* \| head -c (\d+)", command)
        if match is None:
            return await original(record, command, **kwargs)
        start, size = int(match.group(1)) - 1, int(match.group(2))
        return TransportResult(exit_code=0, stdout=base64.b64encode(content[0][start:start + size]).decode(),
                               stderr="")

    transport.run = run  # type: ignore[method-assign]

async def test_log_stream_cursor_resume(deps: Deps, control: httpx.AsyncClient,
                                        identities: Identities, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    script_runner(deps, "probe", finished(0), job["id"])
    await reconcile.reconcile_once(deps)
    serve_log(deps, [b"a\nbb\nccc\ntail"])
    _, token = await identities.api_key(setup["alice"])
    url = f"{JOBS}/{job['id']}/logs/stream"
    full = (await control.get(url, headers=bearer(token))).text
    assert full == ("event: log\nid: 2\ndata: a\n\nevent: log\nid: 5\ndata: bb\n\n"
                    "event: log\nid: 9\ndata: ccc\n\nevent: log\nid: 13\ndata: tail\n\n"
                    "event: end\ndata: finished\n\n")
    resumed = (await control.get(url, headers=bearer(token), params={"after": 5})).text
    assert resumed.startswith("event: log\nid: 9\ndata: ccc\n\n")
    reconnect = (await control.get(url, headers={**bearer(token), "Last-Event-ID": "9"}, params={"after": 0})).text
    assert reconnect == "event: log\nid: 13\ndata: tail\n\nevent: end\ndata: finished\n\n"
    bad = await control.get(url, headers={**bearer(token), "Last-Event-ID": "x"})
    assert bad.status_code == 422

async def test_log_stream_keepalive_and_complete_lines_only(deps: Deps, setup: dict[str, Any]) -> None:
    from wh_server.routers.jobs import LogStreamSettings, _log_stream

    worker = await add_worker(deps, group_id=setup["shared"])
    script_runner(deps, "launch", RUNNING)
    job = await submit(deps, setup["alice"], worker)
    content = [b"one\npart"]
    serve_log(deps, content)
    ticks = iter(range(0, 10_000, 5))
    settings = LogStreamSettings(poll_seconds=0, keepalive_seconds=15, monotonic=lambda: float(next(ticks)))
    stream = _log_stream(deps, job["id"], settings)
    assert await anext(stream) == "event: log\nid: 4\ndata: one\n\n"
    assert await anext(stream) == ": keepalive\n\n"  # quiet live job; the partial line is held back
    content[0] = b"one\npartial\n"
    assert await anext(stream) == "event: log\nid: 12\ndata: partial\n\n"
    await stream.aclose()

# ── Review fixes: forecast-affecting edits bump the revision (R19) ────

async def test_expected_seconds_change_invalidates_preview(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any]
) -> None:
    worker, _, a, b = await _busy_queue(deps, setup)
    url = f"/api/v1/workers/{worker}/queue"
    _, bob_token = await identities.api_key(setup["bob"])
    _, alice_token = await identities.api_key(setup["alice"])

    async def preview() -> str:
        r = await control.post(f"{url}/preview", headers=bearer(bob_token), json={"job_id": b["id"], "to_position": 1})
        return r.json()["preview_id"]

    pid = await preview()
    renamed = await control.patch(f"{JOBS}/{a['id']}", headers=bearer(alice_token), json={"name": "a2"})
    assert renamed.status_code == 200  # no forecast change: the preview stays valid
    ok = await control.post(f"{url}/commit", headers=bearer(bob_token), json={"preview_id": pid})
    assert ok.status_code == 200, ok.text

    # bob (now first) back behind alice: the impacts depend on alice's duration
    pid = (await control.post(f"{url}/preview", headers=bearer(bob_token),
                              json={"job_id": b["id"], "to_position": 2})).json()["preview_id"]
    edited = await control.patch(f"{JOBS}/{a['id']}", headers=bearer(alice_token), json={"expected_seconds": 900})
    assert edited.status_code == 200
    stale = await control.post(f"{url}/commit", headers=bearer(bob_token), json={"preview_id": pid})
    assert stale.status_code == 409 and stale.json()["detail"]["code"] == "QUEUE_CHANGED"
