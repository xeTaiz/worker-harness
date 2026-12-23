"""Remote image updates (CONTRACTS §4.3, §5): hold, send, results, permissions, first-update script."""

from __future__ import annotations

import asyncio
import json
import re
import sqlite3
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from conftest import Identities, WebSession, bearer, launched
from wh_server.auth.principal import Principal
from wh_server.database import Database, Row
from wh_server.deps import Deps
from wh_server.migrations import LATEST_VERSION, STEPS
from wh_server.ports import TailnetIdentity, TransportResult
from wh_server.repos import groups as groups_repo
from wh_server.repos import jobs as jobs_repo
from wh_server.repos import workers as workers_repo
from wh_server.services import jobs as jobs_service
from wh_server.services import leases as leases_service
from wh_server.services import queue as queue_service
from wh_server.services import dispatch, reconcile, registration, runner_staging, worker_updates
from wh_server.services import workers as workers_service
from wh_server.testing.fakes import FakeClock

HARNESS = "/home/wh/.wh"
IDLE = {"jobs": 0, "sessions": 0}
RUNNING = {"state": "running", "runtime": {"pid": 10, "pgid": 11, "boot_id": "b", "runner_version": "1"}}
FINISHED = {"state": "finished", "result": {"exit_code": 0, "descendants_exited": True}}

def gpu(index: int) -> dict[str, Any]:
    return {
        "index": index, "uuid": f"GPU-{index}", "name": "A100", "memory_total_mb": 81920,
        "memory_used_mb": 10, "utilization_percent": 0.0, "busy": False,
        "workload_process_count": 0, "display_only": False, "activity_valid": True,
    }

@dataclass
class Fleet:
    """Workers that report, an administrator's browser and one user."""

    deps: Deps
    control: httpx.AsyncClient
    admin: WebSession
    user: Row

    async def launched(self) -> None:
        await launched(self.deps)

    async def report(self, worker_id: str, **fields: Any) -> dict[str, Any] | None:
        update = await self.heartbeat(worker_id, **fields)
        await self.launched()
        return update

    async def heartbeat(self, worker_id: str, *, tag: str = "tag:wh-worker-shared", **fields: Any) -> dict[str, Any] | None:
        """One heartbeat of an idle worker that supports updates; returns the response's ``update``."""
        peer = f"peer-{worker_id}"
        self.deps.tailnet.identities[peer] = TailnetIdentity(  # type: ignore[attr-defined]
            node_id=f"node-{worker_id}", hostname=worker_id, dns_name=f"{worker_id}.wh.test",
            addresses=[], tags=[tag],
        )
        body = {
            "worker_id": worker_id, "name": worker_id, "ssh_user": "wh", "harness_dir": HARNESS,
            "machine_id_hash": "m", "gpus": [gpu(0)],
            "image_revision": "rev-1", "update_supported": True, "activity": IDLE, **fields,
        }
        response = await registration.register(
            self.deps, peer_ip=peer, report=registration.WorkerReport.model_validate(body), lease_token=None
        )
        return response.update.model_dump() if response.update else None

    async def request(self, worker_id: str, **body: Any) -> dict[str, Any]:
        response = await self.control.post(
            f"/api/v1/workers/{worker_id}/update", headers=self.admin.headers, json=body
        )
        assert response.status_code == 200, response.text
        return response.json()["update"]

    async def cancel(self, worker_id: str) -> httpx.Response:
        response = await self.send_cancel(worker_id)
        await self.launched()
        return response

    async def send_cancel(self, worker_id: str) -> httpx.Response:
        return await self.control.delete(f"/api/v1/workers/{worker_id}/update", headers=self.admin.headers)

    async def view(self, worker_id: str) -> dict[str, Any]:
        return (await self.control.get(f"/api/v1/workers/{worker_id}", headers=self.admin.headers)).json()

    async def update(self, worker_id: str) -> dict[str, Any] | None:
        return (await self.view(worker_id))["update"]

    @property
    def principal(self) -> Principal:
        return Principal(
            user_id=self.user["id"], username=self.user["username"], display_name="",
            is_admin=False, credential_kind="api_key", actor_id="api_key:k",
        )

    async def submit(self, worker_id: str, gpus: int = 0, **fields: Any) -> dict[str, Any]:
        view, _ = await jobs_service.submit_job(self.deps, self.principal, jobs_service.JobCreate(
            worker_id=worker_id, name="train", command="true", gpu_count=gpus, **fields,
        ))
        return view

    async def job(self, job_id: str) -> dict[str, Any]:
        return await jobs_service.get_job(self.deps, self.principal, job_id)

    def on_write(self, action: Callable[[str], Awaitable[None]]) -> list[str]:
        """Run ``action(job_id)`` before a job directory is written; returns the list of launched jobs.
        As on a worker, a probe or stop finds nothing before the job was launched."""
        transport: Any = self.deps.transport
        plain = transport.run
        launched: list[str] = []

        async def run(worker: Any, command: str, **kwargs: Any) -> TransportResult:
            match = re.search(r"/jobs/([0-9a-f-]{36})", command)
            if match and command.startswith("mkdir"):
                await action(match[1])
            elif match and " launch " in command:
                launched.append(match[1])
            elif match and match[1] not in launched:
                return TransportResult(exit_code=0, stdout='{"state": "absent"}', stderr="")
            return await plain(worker, command, **kwargs)

        transport.run = run
        return launched

    def runner(self, command: str, view: dict[str, Any]) -> None:
        filename = runner_staging.load_runner(self.deps).filename
        self.deps.transport.script(  # type: ignore[attr-defined]
            f"python3 {HARNESS}/bin/{filename} {command}", stdout=json.dumps(view)
        )

@pytest.fixture
async def fleet(deps: Deps, control: httpx.AsyncClient, identities: Identities) -> Fleet:
    runner = deps.config.assets_dir / "runner" / "wh_runner.py"
    runner.parent.mkdir(parents=True)
    runner.write_text("fake runner\n")
    admin = await identities.web_session(await identities.admin())
    user = await identities.user("alice")
    shared = await groups_repo.get_group_by_tag(deps.db, "tag:wh-worker-shared")
    assert shared is not None
    async with deps.db.transaction() as tx:
        await groups_repo.add_member(tx, shared["id"], user["id"])
    fleet = Fleet(deps, control, admin, user)
    fleet.runner("launch", RUNNING)
    fleet.runner("probe", RUNNING)
    return fleet

# ── Hold, send, release ───────────────────────────────────────────────

async def test_update_waits_for_the_running_job_and_holds_new_ones(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    await fleet.report("w")
    running = await fleet.submit("w")
    assert running["state"] == "running"

    requested = await fleet.request("w")
    assert (requested["state"], requested["waiting_for"]) == ("waiting", {"jobs": 1, "sessions": 0})
    assert requested["message"] == "waits for 1 job to end" and requested["requested_by"] == "root"
    cpu, on_gpu = await fleet.submit("w"), await fleet.submit("w", gpus=1)
    for job in (cpu, on_gpu):  # the GPU is free and CPU jobs normally start at once
        assert (job["state"], job["worker_update"]) == ("queued", "waiting")
    assert await fleet.report("w") is None  # the server knows the job, whatever the worker reports
    await reconcile.reconcile_once(deps)
    assert (await fleet.job(running["id"]))["worker_update"] is None
    assert (await fleet.job(cpu["id"]))["state"] == "queued"

    fleet.runner("probe", FINISHED)
    await reconcile.reconcile_once(deps)
    assert (await fleet.job(running["id"]))["state"] == "finished"
    order = {"id": requested["id"], "force": False}
    assert await fleet.report("w") == order
    assert (await fleet.update("w"))["state"] == "installing"
    assert await fleet.report("w") == order  # the response may have been lost: same id again

    # The restart: silent for longer than the offline limit, and nothing is lost or refused.
    clock.advance(workers_service.OFFLINE_AFTER_SECONDS + 1)
    await workers_service.mark_stale_workers_offline(deps.db, now=clock())
    late = await fleet.submit("w")
    await reconcile.reconcile_once(deps)
    assert (late["state"], late["worker_update"]) == ("queued", "installing")

    result = {"id": requested["id"], "status": "installing", "message": ""}
    assert await fleet.report("w", image_revision="rev-2", update_result=result) is None
    assert await fleet.report("w") is None  # it confirmed the update: never send it again
    assert (await fleet.job(late["id"]))["state"] == "queued"
    fleet.runner("probe", RUNNING)
    await fleet.report("w", image_revision="rev-2", update_result={**result, "status": "succeeded"})
    for job in (cpu, on_gpu, late):
        assert (await fleet.job(job["id"]))["state"] == "running"
    view = await fleet.view("w")
    assert view["image_revision"] == "rev-2"
    assert (view["update"]["state"], view["update"]["finished_at"]) == ("succeeded", clock())

async def test_a_claimed_job_blocks_the_update(fleet: Fleet) -> None:
    await fleet.report("w")
    fleet.deps.transport.responses.clear()  # type: ignore[attr-defined]  # no reply: the launch may have worked
    assert (await fleet.submit("w"))["state"] == "starting"
    await fleet.request("w")
    assert await fleet.report("w") is None

@pytest.mark.parametrize(("activity", "message"), [
    ({"jobs": 0, "sessions": 2}, "waits for 2 sessions to end"),
    ({"jobs": 1, "sessions": 1}, "waits for 1 job and 1 session to end"),  # a job the server lost track of
    (None, "waits for the worker to report its activity"),
])
async def test_reported_activity_blocks(fleet: Fleet, activity: dict[str, int] | None, message: str) -> None:
    await fleet.report("w")
    await fleet.request("w")
    assert await fleet.report("w", activity=activity) is None
    assert (await fleet.update("w"))["message"] == message
    assert await fleet.report("w") is not None

async def test_worker_that_got_busy_ignores_the_update_and_gets_it_again(fleet: Fleet, clock: FakeClock) -> None:
    await fleet.report("w")
    requested = await fleet.request("w")
    assert await fleet.report("w") is not None
    assert await fleet.report("w", activity={"jobs": 0, "sessions": 1}) is None
    assert (await fleet.update("w"))["state"] == "waiting"
    clock.advance(worker_updates.INSTALL_TIMEOUT_SECONDS + 1)  # a long session is not a silent worker
    await worker_updates.fail_overdue(fleet.deps)
    assert (await fleet.report("w"))["id"] == requested["id"]

async def test_forced_update_is_sent_at_once(fleet: Fleet) -> None:
    await fleet.report("w")
    await fleet.submit("w")
    requested = await fleet.request("w")
    busy = {"jobs": 1, "sessions": 1}
    assert await fleet.report("w", activity=busy) is None
    assert (await fleet.request("w", force=True))["id"] == requested["id"]
    assert (await fleet.request("w"))["force"] is True  # repeating the request does not weaken it
    order = {"id": requested["id"], "force": True}
    assert await fleet.report("w", activity=busy) == order
    assert await fleet.report("w", activity=busy) == order
    assert (await fleet.update("w"))["state"] == "installing"

async def test_offline_worker_waits_and_survives_a_server_restart(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    await fleet.report("w")
    clock.advance(workers_service.OFFLINE_AFTER_SECONDS + 1)
    await workers_service.mark_stale_workers_offline(deps.db, now=clock())
    requested = await fleet.request("w")
    assert requested["message"] == "waits until the worker is online"
    job = await fleet.submit("w")

    async def restart_server() -> None:
        await deps.db.close()
        deps.db = await Database.open(deps.config.db_path)

    await restart_server()
    order = await fleet.report("w")
    assert order is not None and order["id"] == requested["id"]
    await restart_server()
    assert await fleet.report("w") == order
    await fleet.report("w", update_result={"id": order["id"], "status": "succeeded"})
    assert (await fleet.job(job["id"]))["state"] == "running"
    await deps.db.close()

# ── Cancel ────────────────────────────────────────────────────────────

async def test_cancel_starts_the_held_jobs(fleet: Fleet) -> None:
    await fleet.report("w")
    assert (await fleet.cancel("w")).status_code == 404
    await fleet.request("w")
    jobs = [await fleet.submit("w", gpus=1), await fleet.submit("w", gpus=1), await fleet.submit("w")]
    response = await fleet.cancel("w")
    assert response.status_code == 200 and response.json()["update"] is None
    # One GPU: the CPU job does not wait behind the second GPU job.
    states = [await fleet.job(job["id"]) for job in jobs]
    assert [(job["state"], job["queue_position"]) for job in states] == [
        ("running", None), ("queued", 1), ("running", None),
    ]
    assert states[1]["worker_update"] is None

    await fleet.report("idle")
    await fleet.request("idle")
    assert await fleet.report("idle") is not None
    refused = await fleet.cancel("idle")
    assert refused.status_code == 409 and refused.json()["detail"]["code"] == "UPDATE_IN_PROGRESS"

async def test_cancel_after_the_worker_started_is_overtaken_by_its_report(fleet: Fleet) -> None:
    """The worker accepted the update, but a session opened before its next report hid that."""
    await fleet.report("w")
    requested = await fleet.request("w")
    assert await fleet.report("w") is not None
    await fleet.report("w", activity={"jobs": 0, "sessions": 1})
    assert (await fleet.cancel("w")).status_code == 200
    result = {"id": requested["id"], "status": "installing", "message": "downloading"}
    assert await fleet.report("w", update_result=result) is None
    update = await fleet.update("w")
    assert (update["state"], update["message"]) == ("installing", "downloading")
    job = await fleet.submit("w")
    assert job["state"] == "queued"  # the restart will come: nothing starts before it
    await fleet.report("w", update_result={**result, "status": "succeeded"})
    assert (await fleet.job(job["id"]))["state"] == "running"

# ── Launches of released jobs ─────────────────────────────────────────

async def test_job_stopped_before_its_turn_is_never_launched(
    fleet: Fleet, deps: Deps, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(dispatch, "LAUNCH_CONCURRENCY", 1)
    await fleet.report("w")
    await fleet.request("w")
    first, second = await fleet.submit("w"), await fleet.submit("w")
    writing, go_on = asyncio.Event(), asyncio.Event()
    written: list[str] = []

    async def block(job_id: str) -> None:
        written.append(job_id)
        writing.set()
        await go_on.wait()

    launched = fleet.on_write(block)
    await asyncio.wait_for(fleet.send_cancel("w"), 5)
    await asyncio.wait_for(writing.wait(), 5)
    assert (await fleet.job(second["id"]))["state"] == "starting"  # claimed, waits for the first launch
    await jobs_service.stop_job(deps, fleet.principal, second["id"], None)
    await reconcile.reconcile_once(deps)
    go_on.set()
    await fleet.launched()
    assert launched == written == [first["id"]]
    assert [(await fleet.job(job["id"]))["state"] for job in (first, second)] == ["running", "stopped"]

async def test_job_stopped_while_its_directory_is_written_is_never_launched(fleet: Fleet, deps: Deps) -> None:
    """The runner cannot record this stop, because the directory does not exist yet."""
    await fleet.report("w")

    async def stop(job_id: str) -> None:
        await jobs_service.stop_job(deps, fleet.principal, job_id, None)

    launched = fleet.on_write(stop)
    job = await fleet.submit("w")
    await reconcile.reconcile_once(deps)
    assert launched == [] and (await fleet.job(job["id"]))["state"] == "stopped"

@pytest.mark.parametrize("release", ["cancel", "result"])
async def test_responses_do_not_wait_for_launches(fleet: Fleet, deps: Deps, release: str) -> None:
    worker = {"gpus": [gpu(0), gpu(1)]}
    await fleet.report("w", **worker)
    requested = await fleet.request("w")
    jobs = [await fleet.submit("w", gpus=1) for _ in range(3)] + [await fleet.submit("w") for _ in range(9)]
    broken = jobs[4]["id"]
    active = peak = 0
    go_on = asyncio.Event()

    async def write(job_id: str) -> None:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await go_on.wait()
        active -= 1
        if job_id == broken:
            raise RuntimeError("no more file descriptors")

    async def busy() -> None:
        while active < dispatch.LAUNCH_CONCURRENCY:
            await asyncio.sleep(0.005)

    fleet.on_write(write)
    if release == "cancel":
        assert (await asyncio.wait_for(fleet.send_cancel("w"), 5)).status_code == 200
    else:
        await fleet.report("w", **worker)
        result = {"id": requested["id"], "status": "succeeded"}
        await asyncio.wait_for(fleet.heartbeat("w", **worker, update_result=result), 5)
    await asyncio.wait_for(busy(), 5)
    go_on.set()
    await fleet.launched()
    assert peak == dispatch.LAUNCH_CONCURRENCY
    states = {job["id"]: await fleet.job(job["id"]) for job in jobs}
    # The first GPU jobs of the queue got the GPUs, and one failure stopped no other launch.
    assert [states[job["id"]]["gpu_indices"] for job in jobs[:3]] == [[0], [1], []]
    assert [states[job["id"]]["state"] for job in jobs] == (
        ["running", "running", "queued", "running", "starting"] + ["running"] * 7
    )
    broken = ""
    await reconcile.reconcile_once(deps)
    assert (await fleet.job(jobs[4]["id"]))["state"] == "running"

def lose_connection(fleet: Fleet, step: str) -> Callable[[], None]:
    """Every command that contains ``step`` fails like SSH without a connection; returns the repair."""
    transport: Any = fleet.deps.transport
    plain = transport.run

    async def run(worker: Any, command: str, **kwargs: Any) -> TransportResult:
        if step in command:
            return TransportResult(exit_code=255, stdout="", stderr="connection lost")
        return await plain(worker, command, **kwargs)

    transport.run = run

    def repair() -> None:
        transport.run = plain

    return repair

DIRECTORY, STAGING = f"mkdir -p {HARNESS}/jobs", f"mkdir -p {HARNESS}/bin"

@pytest.mark.parametrize("step", [DIRECTORY, STAGING])
async def test_lost_connection_does_not_fail_released_jobs(
    fleet: Fleet, deps: Deps, clock: FakeClock, step: str
) -> None:
    await fleet.report("w")
    await fleet.request("w")
    jobs = [await fleet.submit("w", gpus=1)] + [await fleet.submit("w") for _ in range(7)]
    repair = lose_connection(fleet, step)
    await fleet.cancel("w")
    for _ in range(3):
        clock.advance(reconcile.PASS_INTERVAL_SECONDS)
        await reconcile.reconcile_once(deps)
        await fleet.launched()
    states = [await fleet.job(job["id"]) for job in jobs]
    assert {job["state"] for job in states} == {"starting"} and states[0]["gpu_indices"] == [0]
    repair()
    await reconcile.reconcile_once(deps)
    await fleet.launched()
    assert {(await fleet.job(job["id"]))["state"] for job in jobs} == {"running"}

@pytest.mark.parametrize("step", [DIRECTORY, STAGING])
async def test_jobs_that_cannot_be_launched_release_their_gpus(
    fleet: Fleet, deps: Deps, clock: FakeClock, step: str
) -> None:
    await fleet.report("w")
    lose_connection(fleet, step)
    job = await fleet.submit("w", gpus=1)

    async def attempt(after: float) -> dict[str, Any]:
        clock.advance(after)
        await reconcile.reconcile_once(deps)
        await fleet.launched()
        return await fleet.job(job["id"])

    assert (await attempt(dispatch.LAUNCH_RETRY_SECONDS - 1))["state"] == "starting"
    # Offline: nobody can tell whether launching works, so the time starts again afterwards.
    await deps.db.execute("UPDATE workers SET status='offline'")
    assert (await attempt(3600))["state"] == "starting"
    await fleet.report("w")
    assert (await attempt(0))["state"] == "starting"
    assert (await attempt(dispatch.LAUNCH_RETRY_SECONDS - 1))["state"] == "starting"
    failed = await attempt(1)
    assert failed["state"] == "failed"
    assert failed["failure_reason"].startswith("the job could not be launched for 10 minutes: ")
    assert failed["failure_reason"].endswith("connection lost")
    assert await jobs_repo.allocated_gpus(deps.db, "w") == {}

async def test_job_that_may_be_running_is_never_given_up(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    """Only the reply to the launch command got lost: the process may run and use the GPU."""
    await fleet.report("w")
    lose_connection(fleet, f"python3 {HARNESS}/bin/")
    job = await fleet.submit("w", gpus=1)
    for _ in range(3):
        clock.advance(dispatch.LAUNCH_RETRY_SECONDS)
        await reconcile.reconcile_once(deps)
        await fleet.launched()
    assert (await fleet.job(job["id"]))["state"] == "starting"

async def test_unlaunched_job_can_be_stopped_without_a_connection(
    fleet: Fleet, deps: Deps, clock: FakeClock
) -> None:
    await fleet.report("w")
    lose_connection(fleet, HARNESS)
    job, late = await fleet.submit("w", gpus=1), await fleet.submit("w")
    await jobs_service.stop_job(deps, fleet.principal, job["id"], None)
    await reconcile.reconcile_once(deps)
    await fleet.launched()
    assert (await fleet.job(job["id"]))["state"] == "stopped"

    # The stop comes during the attempt that reaches the time limit.
    row = await jobs_repo.get_job(deps.db, late["id"])
    assert row is not None
    clock.advance(dispatch.LAUNCH_RETRY_SECONDS)
    await jobs_service.stop_job(deps, fleet.principal, late["id"], None)
    await dispatch.launch_attempt_failed(deps, row, "connection lost")
    assert (await fleet.job(late["id"]))["state"] == "stopped"

@pytest.mark.parametrize("repaired", [True, False])
async def test_exceptions_are_logged_and_count_as_failed_attempts(
    fleet: Fleet, deps: Deps, clock: FakeClock, caplog: pytest.LogCaptureFixture, repaired: bool
) -> None:
    transport: Any = deps.transport
    plain = transport.run

    async def broken(*args: Any, **kwargs: Any) -> TransportResult:
        raise OSError("too many open files")

    async def attempt(after: float) -> dict[str, Any]:
        clock.advance(after)
        await reconcile.reconcile_once(deps)
        await fleet.launched()
        return await fleet.job(job["id"])

    await fleet.report("w")
    transport.run = broken
    job = await fleet.submit("w", gpus=1)
    assert f"launching job {job['id']} on worker w failed" in caplog.text and "Traceback" in caplog.text
    assert (await attempt(dispatch.LAUNCH_RETRY_SECONDS - 1))["state"] == "starting"
    if repaired:
        transport.run = plain
        assert (await attempt(1))["state"] == "running"
        return
    failed = await attempt(1)
    assert failed["state"] == "failed" and "too many open files" in failed["failure_reason"]
    assert await jobs_repo.allocated_gpus(deps.db, "w") == {}

async def test_job_gets_a_new_attempt_when_the_connection_returns(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    """The launch command got lost, and nobody could tell for longer than the time limit."""
    await fleet.report("w")
    repair = lose_connection(fleet, DIRECTORY)
    job = await fleet.submit("w", gpus=1)
    repair()
    clock.advance(30)
    repair = lose_connection(fleet, f"python3 {HARNESS}/bin/")
    for _ in range(2):  # the attempt that got lost, then a pass that learns nothing
        await reconcile.reconcile_once(deps)
        await fleet.launched()
        clock.advance(dispatch.LAUNCH_RETRY_SECONDS)
    repair()
    launched_jobs = fleet.on_write(no_action)
    await reconcile.reconcile_once(deps)
    await fleet.launched()
    assert launched_jobs == [job["id"]] and (await fleet.job(job["id"]))["state"] == "running"

# ── Workers whose SSH hangs ───────────────────────────────────────────

async def no_action(job_id: str) -> None:
    pass

@dataclass
class HangingWorker:
    """Its SSH commands do not end before ``go_on`` is set."""

    go_on: asyncio.Event
    commands: list[str]
    active: int = 0
    peak: int = 0

def hang(fleet: Fleet, worker_id: str) -> HangingWorker:
    transport: Any = fleet.deps.transport
    plain = transport.run
    hanging = HangingWorker(asyncio.Event(), [])

    async def run(worker: Any, command: str, **kwargs: Any) -> TransportResult:
        if worker.id == worker_id:
            hanging.commands.append(command)
            hanging.active += 1
            hanging.peak = max(hanging.peak, hanging.active)
            await hanging.go_on.wait()
            hanging.active -= 1
        return await plain(worker, command, **kwargs)

    transport.run = run
    return hanging

async def eventually(check: Callable[[], Awaitable[bool]]) -> None:
    async with asyncio.timeout(5):
        while not await check():
            await asyncio.sleep(0.005)

async def test_hanging_worker_delays_no_other_worker(
    fleet: Fleet, deps: Deps, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(reconcile, "PASS_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(dispatch, "LAUNCH_WAIT_SECONDS", 0.01)
    await fleet.report("a-hangs")
    await fleet.report("good")
    probed = [await fleet.submit("a-hangs", gpus=1), await fleet.submit("a-hangs")]
    await fleet.launched()
    hanging = hang(fleet, "a-hangs")
    # Launches that hang, a queued GPU job, and probes that hang.
    waiting = [await fleet.submit("a-hangs") for _ in range(8)] + [await fleet.submit("a-hangs", gpus=1)]

    async def ends(job: dict[str, Any]) -> bool:
        return (await fleet.job(job["id"]))["state"] == "finished"

    job = await fleet.submit("good")  # in the first pass together with the worker that hangs
    reconciler = asyncio.create_task(reconcile.loop(deps))
    try:
        for _ in range(3):  # also in later passes, while the first one still waits for the other worker
            await eventually(lambda: _is(fleet, job, "running"))
            fleet.runner("probe", FINISHED)
            await eventually(lambda: ends(job))
            fleet.runner("probe", RUNNING)
            job = await fleet.submit("good")
        assert hanging.peak == dispatch.LAUNCH_CONCURRENCY + 1  # one probe at a time, few launches
        hanging.go_on.set()
        await eventually(lambda: _is(fleet, waiting[7], "running"))
    finally:
        reconciler.cancel()
        await asyncio.gather(reconciler, return_exceptions=True)
    launches = [command.rsplit("/", 1)[1] for command in hanging.commands if " launch " in command]
    assert len(launches) == len(set(launches))  # retried in every pass, launched once
    assert (await fleet.job(probed[0]["id"]))["state"] == "running"

async def _is(fleet: Fleet, job: dict[str, Any], state: str) -> bool:
    return (await fleet.job(job["id"]))["state"] == state

@pytest.mark.parametrize("gpus", [0, 1])
@pytest.mark.parametrize("disconnects", [False, True])
async def test_submission_does_not_wait_for_a_hanging_worker(
    fleet: Fleet, monkeypatch: pytest.MonkeyPatch, gpus: int, disconnects: bool
) -> None:
    if not disconnects:
        monkeypatch.setattr(dispatch, "LAUNCH_WAIT_SECONDS", 0.01)
    await fleet.report("w")
    hanging = hang(fleet, "w")
    submission = asyncio.create_task(fleet.submit("w", gpus=gpus))
    if disconnects:
        async def launching() -> bool:
            return bool(hanging.commands)

        await eventually(launching)
        submission.cancel()
        await asyncio.gather(submission, return_exceptions=True)
        assert submission.cancelled()
    else:
        assert (await asyncio.wait_for(submission, 5))["state"] == "starting"
    for _ in range(2):  # passes leave a launch that still runs alone
        await asyncio.wait_for(reconcile.reconcile_once(fleet.deps), 5)
    hanging.go_on.set()
    await fleet.launched()
    (row,) = await jobs_repo.list_worker_jobs(fleet.deps.db, "w", jobs_repo.ACTIVE_STATES)
    assert row["state"] == "running"
    for step in (DIRECTORY, " launch "):
        assert sum(step in command for command in hanging.commands) == 1

# ── Launches and stops around an update ───────────────────────────────

async def test_nothing_is_launched_while_an_update_installs(fleet: Fleet, deps: Deps) -> None:
    """A forced update does not wait for the job, and its restart would end it."""
    await fleet.report("w")
    repair = lose_connection(fleet, HARNESS)
    job = await fleet.submit("w")
    requested = await fleet.request("w", force=True)
    order = await fleet.report("w")
    assert order is not None
    repair()
    written: list[str] = []

    async def write(job_id: str) -> None:
        written.append(job_id)

    started = fleet.on_write(write)
    result = {"id": requested["id"], "status": "installing"}
    for report in ({}, {"update_result": result}):  # sent, then confirmed
        await fleet.report("w", **report)
        await reconcile.reconcile_once(deps)
        await fleet.launched()
    assert written == started == [] and (await fleet.job(job["id"]))["state"] == "starting"
    await fleet.report("w", update_result={**result, "status": "succeeded"})
    await reconcile.reconcile_once(deps)
    await fleet.launched()
    assert started == [job["id"]] and (await fleet.job(job["id"]))["state"] == "running"

@pytest.mark.parametrize("step", [STAGING, DIRECTORY])
async def test_update_sent_before_the_launch_holds_the_job(fleet: Fleet, deps: Deps, step: str) -> None:
    await fleet.report("w")
    await fleet.request("w", force=True)
    await deps.db.execute("UPDATE worker_updates SET state='cancelled'")
    transport: Any = deps.transport
    plain = transport.run

    async def run(worker: Any, command: str, **kwargs: Any) -> TransportResult:
        if command.startswith(step):
            await deps.db.execute("UPDATE worker_updates SET state='waiting'")
            assert await fleet.heartbeat("w") is not None
        return await plain(worker, command, **kwargs)

    transport.run = run
    job = await fleet.submit("w")
    assert job["state"] == "starting"
    assert not any(" launch " in call.command for call in transport.calls)

@pytest.mark.parametrize("lost", [None, DIRECTORY, f"python3 {HARNESS}/bin/"])
async def test_stop_on_an_offline_worker(fleet: Fleet, deps: Deps, lost: str | None) -> None:
    """Only a job for which no launch command was ever sent can end without the worker."""
    await fleet.report("w")
    if lost:
        lose_connection(fleet, lost)
    job = await fleet.submit("w")
    await deps.db.execute("UPDATE workers SET status='offline'")
    await jobs_service.stop_job(deps, fleet.principal, job["id"], "enough")
    stopped = lost == DIRECTORY
    assert (await fleet.job(job["id"]))["state"] == ("stopped" if stopped else "stopping")
    if stopped:
        (event,) = await deps.db.fetchall("SELECT details FROM events WHERE type='job_stopped'")
        assert json.loads(event["details"])["stop_reason"] == "enough"

async def test_lost_launch_command_may_still_arrive_on_an_offline_worker(fleet: Fleet, deps: Deps) -> None:
    await fleet.report("w")
    repair = lose_connection(fleet, f"python3 {HARNESS}/bin/")
    job = await fleet.submit("w")
    repair()
    lose_connection(fleet, DIRECTORY)
    fleet.runner("probe", {"state": "absent"})
    await reconcile.reconcile_once(deps)
    await fleet.launched()
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row is not None and "connection lost" in row["launch_error"]  # the second attempt sent nothing
    await deps.db.execute("UPDATE workers SET status='offline'")
    await jobs_service.stop_job(deps, fleet.principal, job["id"], None)
    assert (await fleet.job(job["id"]))["state"] == "stopping"

async def test_stop_during_a_write_error_ends_as_stopped(fleet: Fleet, deps: Deps) -> None:
    await fleet.report("w")

    async def stop(job_id: str) -> None:
        await jobs_service.stop_job(deps, fleet.principal, job_id, None)

    fleet.on_write(stop)
    deps.transport.script(  # type: ignore[attr-defined]
        DIRECTORY, exit_code=runner_staging.WRITE_ERROR_EXIT_CODE, stderr="disk full"
    )
    job = await fleet.submit("w")
    assert (job["state"], job["stop_reason"]) == ("stopped", "user_requested")

# ── Results ───────────────────────────────────────────────────────────

async def test_failure_releases_the_jobs_and_allows_a_new_request(fleet: Fleet) -> None:
    await fleet.report("w")
    first = await fleet.request("w")
    job = await fleet.submit("w")
    await fleet.report("w")
    result = {"id": first["id"], "status": "failed", "message": "download failed"}
    await fleet.report("w", update_result=result)
    update = await fleet.update("w")
    assert (update["state"], update["message"]) == ("failed", "download failed")
    assert (await fleet.job(job["id"]))["state"] == "running"

    fleet.runner("probe", FINISHED)
    await reconcile.reconcile_once(fleet.deps)
    second = await fleet.request("w")
    assert second["id"] != first["id"]
    # Workers keep reporting their last result: it says nothing about the new update.
    assert await fleet.report("w", update_result=result) == {"id": second["id"], "force": False}
    assert (await fleet.update("w"))["state"] == "installing"

async def test_silent_worker_does_not_hold_jobs_forever(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    await fleet.report("w")
    requested = await fleet.request("w")
    job = await fleet.submit("w")
    await fleet.report("w")
    result = {"id": requested["id"], "status": "installing"}
    await fleet.report("w", update_result=result)
    clock.advance(worker_updates.INSTALL_TIMEOUT_SECONDS)
    await worker_updates.fail_overdue(deps)
    assert (await fleet.update("w"))["state"] == "installing"
    clock.advance(1)
    await worker_updates.fail_overdue(deps)
    update = await fleet.update("w")
    assert (update["state"], update["message"]) == ("failed", "the worker reported no result within 30 minutes")
    await reconcile.reconcile_once(deps)
    await fleet.launched()
    assert (await fleet.job(job["id"]))["state"] == "running"

    assert await fleet.report("w", update_result=result) is None  # still busy: no new hold
    assert (await fleet.update("w"))["state"] == "failed"
    await fleet.report("w", update_result={**result, "status": "succeeded"})
    assert (await fleet.update("w"))["state"] == "succeeded"

async def test_unconfirmed_update_is_not_delivered_late(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    """The launcher restarts the worker up to 24 minutes after the delivery, so a late one would
    restart it after the jobs were released."""
    await fleet.report("w")
    requested = await fleet.request("w", force=True)
    order = await fleet.report("w")
    assert order is not None
    clock.advance(worker_updates.REPEAT_SECONDS)
    assert await fleet.report("w") == order
    clock.advance(worker_updates.CONFIRM_SECONDS)  # the launcher may have accepted the last one just now
    assert await fleet.report("w") is None
    held = await fleet.submit("w")
    assert held["worker_update"] == "installing"
    clock.advance(1)
    foreign = {"id": str(uuid.uuid4()), "status": "installing"}  # worker-update.sh uses its own ids
    assert await fleet.report("w", update_result=foreign) is None
    update = await fleet.update("w")
    assert (update["state"], update["message"]) == ("failed", "the worker did not accept the update")
    assert (await fleet.job(held["id"]))["state"] == "running"

    # The worker accepted the last delivery after all, and could not say so earlier.
    await fleet.report("w", update_result={"id": requested["id"], "status": "installing"})
    assert (await fleet.submit("w"))["worker_update"] == "installing"

async def test_silent_worker_fails_an_unconfirmed_update(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    await fleet.report("w")
    await fleet.request("w")
    await fleet.report("w")
    clock.advance(worker_updates.INSTALL_TIMEOUT_SECONDS)
    await worker_updates.fail_overdue(deps)
    assert (await fleet.update("w"))["state"] == "installing"
    clock.advance(1)
    await worker_updates.fail_overdue(deps)
    assert (await fleet.update("w"))["state"] == "failed"

async def test_results_of_unknown_updates_are_ignored(fleet: Fleet) -> None:
    foreign = {"id": str(uuid.uuid4()), "status": "succeeded"}  # worker-update.sh uses its own ids
    assert await fleet.report("w", update_result=foreign) is None
    assert await fleet.update("w") is None
    requested = await fleet.request("w")
    assert await fleet.report("w", update_result=foreign) == {"id": requested["id"], "force": False}
    assert await fleet.report("w", update_result={**foreign, "status": "failed"}) is not None
    assert (await fleet.update("w"))["state"] == "installing"

async def test_late_confirmation_keeps_the_jobs_waiting(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    await fleet.report("w")
    requested = await fleet.request("w")
    await fleet.report("w")
    clock.advance(20 * 60)  # accepted, but the server was out of reach
    result = {"id": requested["id"], "status": "installing"}
    await fleet.report("w", update_result=result)
    clock.advance(worker_updates.INSTALL_TIMEOUT_SECONDS)
    await fleet.report("w", update_result=result)
    await worker_updates.fail_overdue(deps)
    assert (await fleet.update("w"))["state"] == "installing"
    clock.advance(1)
    await worker_updates.fail_overdue(deps)
    assert (await fleet.update("w"))["state"] == "failed"

async def test_worker_that_lost_update_support_is_not_held(fleet: Fleet) -> None:
    await fleet.report("w")
    await fleet.request("w")
    job = await fleet.submit("w")
    await fleet.report("w", update_supported=False)
    assert (await fleet.update("w"))["state"] == "failed"
    assert (await fleet.job(job["id"]))["state"] == "running"

# ── Who may update what ───────────────────────────────────────────────

async def test_only_an_administrators_browser_may_update(
    fleet: Fleet, control: httpx.AsyncClient, identities: Identities
) -> None:
    await fleet.report("w")
    alice = await identities.web_session(fleet.user)
    _, admin_key = await identities.api_key(fleet.admin.user)
    for headers, status, code in (
        ({}, 401, "UNAUTHENTICATED"),
        (alice.headers, 403, "ADMIN_REQUIRED"),
        (bearer(admin_key), 403, "WEB_SESSION_REQUIRED"),
    ):
        for method, path in (("POST", "w/update"), ("DELETE", "w/update"), ("POST", "update")):
            response = await control.request(method, f"/api/v1/workers/{path}", headers=headers)
            assert (response.status_code, response.json()["detail"]["code"]) == (status, code)
    assert await fleet.update("w") is None

async def test_unsupported_workers(fleet: Fleet, deps: Deps, control: httpx.AsyncClient) -> None:
    await fleet.report("old", image_revision=None, update_supported=False, activity=None)
    view = await fleet.view("old")
    assert (view["image_revision"], view["update_supported"], view["update"]) == (None, False, None)
    assert view["activity"] == {"jobs": 0, "sessions": None}
    async with deps.db.transaction() as tx:
        lease, _ = await leases_service.create_local_lease_for_install(
            deps, tx, owner_user_id=fleet.user["id"], actor_id="test", now=deps.clock(),
            spec={"name": "eph", "launcher": "local", "gpu_count": 0, "walltime_seconds": 3600},
        )

    async def refused(worker_id: str) -> tuple[int, dict[str, str]]:
        response = await control.post(f"/api/v1/workers/{worker_id}/update", headers=fleet.admin.headers)
        return response.status_code, response.json()["detail"]

    status, detail = await refused("old")
    assert (status, detail["code"]) == (409, "UPDATE_NOT_SUPPORTED")
    assert "curl -fsSL https://wh.test/worker-update.sh | bash" in detail["message"]
    status, detail = await refused(lease["worker_id"])
    assert (status, detail["code"]) == (409, "UPDATE_NOT_SUPPORTED") and "curl" not in detail["message"]
    assert (await refused("nobody"))[0] == 404

    await fleet.report("new")
    await fleet.report("busy")
    pending = await fleet.request("busy", force=True)
    response = await control.post("/api/v1/workers/update", headers=fleet.admin.headers)
    assert response.json() == {
        "requested": [{"worker_id": "busy", "name": "busy"}, {"worker_id": "new", "name": "new"}],
        "unsupported": [{"worker_id": "old", "name": "old"}],
        "command": "curl -fsSL https://wh.test/worker-update.sh | bash",
    }
    assert (await fleet.update("new"))["state"] == "waiting"
    assert await fleet.update("busy") == pending  # unchanged

async def test_first_update_script_is_public(deps: Deps, control: httpx.AsyncClient) -> None:
    assert (await control.get("/worker-update.sh")).status_code == 503
    script = deps.config.assets_dir / "worker" / "install" / "worker-update.sh"
    script.parent.mkdir(parents=True)
    script.write_text("#!/usr/bin/env bash\necho {{TOKEN}}\n")
    response = await control.get("/worker-update.sh")
    assert response.status_code == 200 and response.text == script.read_text()
    assert response.headers["content-type"].startswith("text/x-shellscript")

# ── Other jobs on the same machine ────────────────────────────────────

@dataclass
class Pair:
    """A personal and a pool worker with the same two GPUs."""

    fleet: Fleet
    storage: str

    async def report(self, worker_id: str, **fields: Any) -> dict[str, Any] | None:
        pool = {"tag": "tag:wh-pool-alice", "storages": [{"storage_id": self.storage, "path": "/data/sets"}]}
        kind = {"tag": "tag:wh-personal-alice"} if worker_id == "home" else pool
        return await self.fleet.report(worker_id, gpus=[gpu(0), gpu(1)], **kind, **fields)

    async def submit(self, worker_id: str, gpus: int) -> dict[str, Any]:
        self.fleet.deps.clock.advance(1)  # type: ignore[attr-defined]
        storages = {} if worker_id == "home" else {"storages": ["sets"]}
        return await self.fleet.submit(worker_id, gpus=gpus, **storages)

    async def reconcile(self) -> None:
        await reconcile.reconcile_once(self.fleet.deps)
        await asyncio.gather(*reconcile._background_stop_tasks)
        await self.fleet.launched()

    async def go_offline(self, worker_id: str) -> None:
        await self.fleet.deps.db.execute("UPDATE workers SET status='offline' WHERE id=?", (worker_id,))

@pytest.fixture
async def pair(fleet: Fleet, deps: Deps) -> Pair:
    pair = Pair(fleet, str(uuid.uuid4()))
    await deps.db.execute(
        "INSERT INTO storages (id, name, description, created_at) VALUES (?, 'sets', '', 1)", (pair.storage,)
    )
    await pair.report("home")
    await pair.report("home-pool")
    return pair

@pytest.mark.parametrize("slow", [0, 1])
@pytest.mark.parametrize("first", ["home", "home-pool"])
async def test_retried_jobs_do_not_share_gpus_with_the_paired_worker(
    fleet: Fleet, deps: Deps, pair: Pair, first: str, slow: int
) -> None:
    """Claims of an offline worker do not count, so the other worker took the GPUs of these jobs."""
    other = "home-pool" if first == "home" else "home"
    repair = lose_connection(fleet, HARNESS)
    mine = [await pair.submit(first, 1), await pair.submit(first, 1)]
    await pair.go_offline(first)
    repair()

    async def go_back_in_turn(job_id: str) -> None:
        if job_id == mine[slow]["id"] and (await fleet.job(taken["id"]))["state"] == "running":
            await eventually(lambda: _is(fleet, mine[1 - slow], "queued"))

    started = fleet.on_write(go_back_in_turn)
    later = await pair.submit(first, 1)
    taken = await pair.submit(other, 2)
    assert (taken["state"], taken["gpu_indices"]) == ("running", [0, 1])
    await pair.report(first)
    revision = (await queue_service.get_board(deps, fleet.principal, first))["revision"]
    fleet.runner("stop", RUNNING)
    await pair.reconcile()
    assert started == [taken["id"]]
    views = [await fleet.job(job["id"]) for job in (*mine, later)]
    assert [(job["state"], job["queue_position"], job["gpu_indices"]) for job in views] == [
        ("queued", 1, []), ("queued", 2, []), ("queued", 3, []),
    ]
    assert (await queue_service.get_board(deps, fleet.principal, first))["revision"] == revision + 2

    await pair.reconcile()
    ended = await fleet.job(taken["id"])
    if first == "home":  # the owner's job preempts the pool job
        assert (ended["state"], ended["stop_reason"]) == ("stopping", "preempted")
    else:
        assert ended["state"] == "running"
    assert started == [taken["id"]]
    row = await jobs_repo.get_job(deps.db, taken["id"])
    assert row is not None
    await dispatch.apply_result(deps, row, FINISHED)
    await pair.reconcile()
    assert sorted(started[1:]) == sorted(job["id"] for job in mine)
    assert [(await fleet.job(job["id"]))["gpu_indices"] for job in (*mine, later)] == [[0], [1], []]

async def test_pool_job_that_started_during_an_update_yields_to_the_retried_job(
    fleet: Fleet, deps: Deps, pair: Pair
) -> None:
    repair = lose_connection(fleet, HARNESS)
    mine = await pair.submit("home", 1)
    requested = await fleet.request("home", force=True)
    assert await pair.report("home") is not None
    repair()
    await pair.go_offline("home")  # the restart
    started = fleet.on_write(no_action)
    taken = await pair.submit("home-pool", 2)
    assert taken["state"] == "running"

    fleet.runner("stop", RUNNING)
    await pair.report("home", update_result={"id": requested["id"], "status": "succeeded"})
    await pair.reconcile()
    await pair.reconcile()
    assert started == [taken["id"]] and (await fleet.job(mine["id"]))["state"] == "queued"
    ended = await fleet.job(taken["id"])
    assert (ended["state"], ended["stop_reason"]) == ("stopping", "preempted")
    row = await jobs_repo.get_job(deps.db, taken["id"])
    assert row is not None
    await dispatch.apply_result(deps, row, FINISHED)
    await pair.reconcile()
    assert started == [taken["id"], mine["id"]] and (await fleet.job(mine["id"]))["state"] == "running"

async def test_lost_command_is_remembered_when_a_job_is_queued_again(fleet: Fleet, deps: Deps, pair: Pair) -> None:
    """The first launch command may still arrive, so an offline worker cannot end the job alone."""
    repair = lose_connection(fleet, f"python3 {HARNESS}/bin/")
    mine = await pair.submit("home-pool", 1)
    repair()
    repair = lose_connection(fleet, DIRECTORY)
    fleet.runner("probe", {"state": "absent"})
    await pair.reconcile()
    await pair.go_offline("home-pool")
    repair()
    fleet.runner("probe", RUNNING)
    taken = await pair.submit("home", 2)
    await pair.report("home-pool")
    await pair.reconcile()
    assert (await fleet.job(mine["id"]))["state"] == "queued"
    row = await jobs_repo.get_job(deps.db, taken["id"])
    assert row is not None
    await dispatch.apply_result(deps, row, FINISHED)
    lose_connection(fleet, HARNESS)
    await pair.reconcile()
    assert (await fleet.job(mine["id"]))["state"] == "starting"
    await pair.go_offline("home-pool")
    await jobs_service.stop_job(deps, fleet.principal, mine["id"], None)
    assert (await fleet.job(mine["id"]))["state"] == "stopping"

async def test_held_jobs_end_no_other_job(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    """Held GPU jobs cannot use a freed GPU, so nothing is preempted or handed off for them."""
    personal, pool = {"tag": "tag:wh-personal-alice"}, {"tag": "tag:wh-pool-alice"}
    storage = str(uuid.uuid4())
    await deps.db.execute(
        "INSERT INTO storages (id, name, description, created_at) VALUES (?, 'sets', '', 1)", (storage,)
    )
    await fleet.report("home", **personal)
    await fleet.report("home-pool", **pool, storages=[{"storage_id": storage, "path": "/data/sets"}])
    await fleet.request("home")
    owner_job = await fleet.submit("home", gpus=1)
    pool_job = await fleet.submit("home-pool", gpus=1, storages=["sets"])
    assert (owner_job["state"], pool_job["state"]) == ("queued", "running")
    await fleet.submit("home", gpus=1)
    assert (await fleet.job(pool_job["id"]))["state"] == "running"

    await fleet.report("shared")
    idle_job = await fleet.submit("shared", gpus=1)
    await reconcile.reconcile_once(deps)
    await fleet.request("shared")
    await fleet.submit("shared", gpus=1)
    clock.advance(reconcile.GPU_IDLE_SECONDS + 1)
    await reconcile.reconcile_once(deps)
    assert [(await fleet.job(job["id"]))["state"] for job in (pool_job, idle_job)] == ["running", "running"]

async def test_boards_show_the_update_and_expect_no_start_before_it(fleet: Fleet, deps: Deps, clock: FakeClock) -> None:
    await fleet.report("w", gpus=[gpu(0), gpu(1)])
    await fleet.submit("w", expected_seconds=500)
    await fleet.request("w")
    job = await fleet.submit("w", gpus=1)
    board = await queue_service.get_board(deps, fleet.principal, "w")
    entry = next(entry for entry in board["entries"] if entry["job_id"] == job["id"])
    assert board["worker_update"] == "waiting"
    assert (entry["eta_start"], entry["eta_assumed"]) == (clock() + 500, True)
    (worker,) = (await queue_service.job_board(deps, None))["workers"]
    assert worker["worker_update"] == "waiting"

# ── Migration ─────────────────────────────────────────────────────────

async def test_production_database_of_schema_5_can_update_workers(tmp_path: Path) -> None:
    path = tmp_path / "v5.sqlite"
    connection = sqlite3.connect(path)
    for step in STEPS[:5]:
        connection.executescript(step.SQL)
    connection.executescript("""
        PRAGMA user_version = 5;
        INSERT INTO users (id, username, display_name, created_at, updated_at) VALUES ('u1', 'alice', 'Alice', 1, 1);
        INSERT INTO worker_groups (id, name, kind, tailnet_tag, created_at)
            VALUES ('g1', 'shared', 'shared', 'tag:wh-worker-shared', 1);
        INSERT INTO workers (id, name, kind, group_id, status, gpus, environment, created_at)
            VALUES ('w1', 'gpu1', 'shared', 'g1', 'online', '[]', '{"home_mounts": []}', 1);
        INSERT INTO jobs (id, owner_user_id, actor_id, worker_id, worker_name, name, command, gpu_count, state,
                          queue_position, created_at)
            VALUES ('j1', 'u1', 'api_key:k', 'w1', 'gpu1', 'a', 'true', 1, 'running', NULL, 1),
                   ('j2', 'u1', 'api_key:k', 'w1', 'gpu1', 'b', 'true', 1, 'queued', 1, 2);
    """)
    connection.close()
    db = await Database.open(path)
    try:
        assert await db.user_version() == LATEST_VERSION
        worker = await workers_repo.get_worker(db, "w1")
        assert worker is not None
        running = await worker_updates.activity(db, worker)
        assert running == {"jobs": 1, "sessions": None} and not worker_updates.supported(worker)
        assert await worker_updates.update_view(db, worker, running) is None
        queued = await jobs_repo.get_job(db, "j2")
        assert queued is not None and jobs_service.job_view(queued)["worker_update"] is None
        await db.execute(
            "INSERT INTO worker_updates (worker_id, id, state, requested_by, requested_at) "
            "VALUES ('w1', 'x', 'waiting', 'u1', 3)"
        )
        queued = await jobs_repo.get_job(db, "j2")
        assert queued is not None and jobs_service.job_view(queued)["worker_update"] == "waiting"
        assert await db.fetchall("PRAGMA foreign_key_check") == []
    finally:
        await db.close()
