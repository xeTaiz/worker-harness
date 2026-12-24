"""Marimo notebooks: port reservation, lifecycle and state (CONTRACTS §4.7)."""

from __future__ import annotations

import asyncio
import json
import shlex
import uuid
from typing import Any, get_args

import httpx
import pytest

from conftest import Identities, bearer
from wh_server.database import Row
from wh_server.deps import Deps
from wh_server.repos import groups as groups_repo
from wh_server.repos import jobs as jobs_repo
from wh_server.repos import workers as workers_repo
from wh_server.routers.jobs import JobState
from wh_server.services import jobs as jobs_service
from wh_server.services import runner_staging
from wh_server.services.notebooks import JOB_TO_NOTEBOOK_STATE
from wh_server.testing.fakes import FakeWorkerTransport

NOTEBOOKS = "/api/v1/notebooks"
HARNESS = "/home/wh/.wh"
RUNNING = {"state": "running", "runtime": {"pid": 10, "pgid": 11, "boot_id": "b", "runner_version": "1"}}
STOPPED = {"state": "finished", "result": {
    "exit_code": None, "signal": 15, "finished_at": None, "boot_id": "b",
    "descendants_exited": True, "stop_reason": "notebook_deleted",
}}


async def add_worker(deps: Deps, owner: Row) -> str:
    group = await groups_repo.get_personal_group(deps.db, owner["id"])
    assert group is not None
    worker_id = str(uuid.uuid4())
    async with deps.db.transaction() as tx:
        await workers_repo.insert_worker(
            tx, worker_id=worker_id, name="laptop", kind="personal", group_id=group["id"],
            owner_user_id=owner["id"], now=deps.clock(),
        )
        await workers_repo.record_registration(tx, worker_id, fields={
            "tailnet_dns_name": "laptop.wh.test.", "tailnet_addresses": ["100.64.0.7", "fd7a::1"],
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
        "worker": await add_worker(deps, alice),
    }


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
    token = notebook["marimo_token"]
    assert len(token) >= 32
    assert set(notebook) == {"id", "worker_id", "job_id", "remote_port", "marimo_token", "state"}
    assert notebook["remote_port"] == 28000
    expected = (
        f"printf '%s\\n' {shlex.quote(token)} | marimo -q edit --headless --skip-update-check "
        "--host 127.0.0.1 --port 28000 --token --token-password-file - nb.py"
    )
    assert job["command"] == expected
    assert job_script(deps, job["id"]) == f"#!/bin/bash\ncd /data/proj || exit 97\n{expected}\n"

    # the next notebook on the worker takes the next free port
    second = (await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "~",
    })).json()
    assert second["remote_port"] == 28001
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

    # deletion stops the job and removes the notebook
    script_runner(deps, "stop", STOPPED)
    assert (await control.delete(f"{NOTEBOOKS}/{notebook['id']}", headers=world["alice_key"])).status_code == 204
    stopped = await jobs_repo.get_job(deps.db, notebook["job_id"])
    assert stopped is not None and stopped["state"] == "stopped" and stopped["stop_reason"] == "notebook_deleted"
    stop_calls = [c.command for c in deps.transport.calls if " stop " in c.command]  # type: ignore[attr-defined]
    assert stop_calls and f"/jobs/{notebook['job_id']}" in stop_calls[0]
    assert [n["id"] for n in (await control.get(NOTEBOOKS, headers=world["alice_key"])).json()] == [second["id"]]
    assert (await control.get(f"{NOTEBOOKS}/{notebook['id']}", headers=world["alice_key"])).status_code == 404

    # the freed port is reused
    third = (await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "/data/proj",
    })).json()
    assert third["remote_port"] == 28000
    third_job = await jobs_repo.get_job(deps.db, third["job_id"])
    assert third_job is not None and "--port 28000 " in third_job["command"]


async def test_notebook_state_follows_job(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None
) -> None:
    script_runner(deps, "launch", RUNNING)
    notebook = (await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "/data/proj",
    })).json()
    await jobs_repo.update_job(deps.db, notebook["job_id"], {"state": "failed"})
    view = (await control.get(f"{NOTEBOOKS}/{notebook['id']}", headers=world["alice_key"])).json()
    assert view["state"] == "failed"
    assert view["remote_port"] == 28000
    assert set(JOB_TO_NOTEBOOK_STATE) == set(get_args(JobState))
    listed = (await control.get(NOTEBOOKS, headers=world["alice_key"])).json()
    assert [n["state"] for n in listed] == ["failed"]
    # a terminal notebook releases its port
    again = await control.post(NOTEBOOKS, headers=world["alice_key"], json={
        "worker_id": world["worker"], "cwd": "/data/proj",
    })
    assert again.json()["remote_port"] == 28000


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
    notebooks = [response.json() for response in responses]
    assert sorted(n["remote_port"] for n in notebooks) == [28000, 28001, 28002]
    for notebook in notebooks:
        job = await jobs_repo.get_job(deps.db, notebook["job_id"])
        assert job is not None and f"--port {notebook['remote_port']} " in job["command"]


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
    assert created.json()["remote_port"] == 28000


class SlowSubmit:
    """Holds ``submit_job`` before or after the real call until ``release`` is set."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, after: bool = False) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        original = jobs_service.submit_job

        async def submit(*args: Any) -> Any:
            result = await original(*args) if after else None
            self.entered.set()
            await self.release.wait()
            return result or await original(*args)

        monkeypatch.setattr(jobs_service, "submit_job", submit)


async def test_listing_during_creation_keeps_the_reservation(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    script_runner(deps, "launch", RUNNING)
    slow = SlowSubmit(monkeypatch)
    creation = asyncio.create_task(control.post(
        NOTEBOOKS, headers=world["alice_key"], json={"worker_id": world["worker"], "cwd": "/d"},
    ))
    await slow.entered.wait()
    (pending,) = (await control.get(NOTEBOOKS, headers=world["alice_key"])).json()
    assert (pending["state"], pending["job_id"], pending["remote_port"]) == ("starting", None, 28000)
    slow.release.set()
    created = await creation
    assert created.status_code == 201
    assert created.json() == {**pending, "state": "running", "job_id": created.json()["job_id"]}
    assert created.json()["job_id"]
    assert (await control.get(NOTEBOOKS, headers=world["alice_key"])).json() == [created.json()]


async def test_cancelled_creation_releases_the_port(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    slow = SlowSubmit(monkeypatch)
    creation = asyncio.create_task(control.post(
        NOTEBOOKS, headers=world["alice_key"], json={"worker_id": world["worker"], "cwd": "/d"},
    ))
    await slow.entered.wait()
    creation.cancel()
    with pytest.raises(asyncio.CancelledError):
        await creation
    assert await deps.db.fetchall("SELECT id FROM notebooks") == []


async def test_deletion_during_creation_stops_the_job(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    script_runner(deps, "launch", RUNNING)
    script_runner(deps, "stop", STOPPED)
    slow = SlowSubmit(monkeypatch, after=True)
    creation = asyncio.create_task(control.post(
        NOTEBOOKS, headers=world["alice_key"], json={"worker_id": world["worker"], "cwd": "/d"},
    ))
    await slow.entered.wait()
    (pending,) = (await control.get(NOTEBOOKS, headers=world["alice_key"])).json()
    assert (await control.delete(f"{NOTEBOOKS}/{pending['id']}", headers=world["alice_key"])).status_code == 204
    slow.release.set()
    assert (await creation).status_code == 404
    assert (await control.get(NOTEBOOKS, headers=world["alice_key"])).json() == []
    (job,) = await deps.db.fetchall("SELECT state, stop_reason FROM jobs")
    assert job == {"state": "stopped", "stop_reason": "notebook_deleted"}


async def test_abandoned_reservation_becomes_failed(
    deps: Deps, control: httpx.AsyncClient, world: dict[str, Any], runner_asset: None
) -> None:
    """A server that ended during a creation leaves a notebook without a job."""
    script_runner(deps, "launch", RUNNING)
    await deps.db.execute(
        """INSERT INTO notebooks (id, owner_user_id, worker_id, remote_port, cwd, url_token, state, created_at)
           VALUES ('n1', ?, ?, 28000, '/d', 't', 'starting', 1)""",
        (world["alice"]["id"], world["worker"]),
    )
    (listed,) = (await control.get(NOTEBOOKS, headers=world["alice_key"])).json()
    assert listed["state"] == "failed"
