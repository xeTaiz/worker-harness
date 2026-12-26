"""Jobs for exact GPUs, the queue rule and its projection, and declared minimums (CONTRACTS §4.4)."""

from __future__ import annotations

import asyncio
import json
import random
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from conftest import Identities, bearer, launched
from test_jobs_queue import (  # noqa: F401  (fixtures used by name)
    JOBS,
    RUNNING,
    add_worker,
    finished,
    gpu,
    principal,
    runner_asset,
    script_runner,
    set_gpus,
    setup,
    submit,
)
from wh_server.deps import Deps
from wh_server.errors import ApiError
from wh_server.repos import groups as groups_repo
from wh_server.repos import jobs as jobs_repo
from wh_server.repos import queue as queue_repo
from wh_server.services import dispatch, reconcile
from wh_server.services import jobs as jobs_service
from wh_server.services import queue as queue_service
from wh_server.services.board_projection import (
    PendingRequest,
    Resources,
    RunningClaim,
    claims,
    new_job,
    project,
)
from wh_server.testing.fakes import FakeClock

NOW = 100_000.0

async def job_of(deps: Deps, job: dict[str, Any]) -> dict[str, Any]:
    row = await jobs_repo.get_job(deps.db, job["id"])
    assert row is not None
    return jobs_service.job_view(row)

async def end(deps: Deps, worker: str, *jobs: dict[str, Any]) -> None:
    """The jobs finish, and the queue goes on."""
    for job in jobs:
        row = await jobs_repo.get_job(deps.db, job["id"])
        assert row is not None and await dispatch.apply_result(deps, row, finished(0))
    await dispatch.dispatch_worker(deps, worker)
    await launched(deps)

def visible_devices(deps: Deps, job: dict[str, Any]) -> str:
    """``CUDA_VISIBLE_DEVICES`` of the job's directory."""
    for call in deps.transport.calls:  # type: ignore[attr-defined]
        if call.stdin and call.stdin.startswith(b"{"):
            env = json.loads(json.loads(call.stdin)["env.json"]["content"])
            if env["WH_JOB_ID"] == job["id"]:
                return env["CUDA_VISIBLE_DEVICES"]
    raise AssertionError("the job was not launched")

@pytest.fixture
async def worker(deps: Deps, setup: dict[str, Any]) -> str:  # noqa: F811
    script_runner(deps, "launch", RUNNING)
    return await add_worker(deps, group_id=setup["shared"], gpus=2)

# ── Queue rule in dispatch ────────────────────────────────────────────

async def test_jobs_for_other_gpus_pass_a_waiting_job(deps: Deps, setup: dict[str, Any], worker: str) -> None:
    first = await submit(deps, setup["alice"], worker, gpus=[1])
    assert (first["state"], first["gpu_count"], first["gpus"], first["gpu_indices"]) == ("running", 1, [1], [1])
    waiting = await submit(deps, setup["alice"], worker, gpus=[1])
    other = await submit(deps, setup["bob"], worker, gpus=[0])
    assert (waiting["state"], other["state"], other["gpu_indices"]) == ("queued", "running", [0])
    await end(deps, worker, other)
    any_gpu = await submit(deps, setup["bob"], worker, gpu_count=1)
    assert (any_gpu["state"], any_gpu["gpu_indices"], any_gpu["gpus"]) == ("running", [0], None)
    assert (await job_of(deps, waiting))["queue_position"] == 1

async def test_waiting_job_for_two_gpus_reserves_both(deps: Deps, setup: dict[str, Any], worker: str) -> None:
    busy = await submit(deps, setup["alice"], worker, gpus=[1])
    both = await submit(deps, setup["alice"], worker, gpus=[1, 0])
    one = await submit(deps, setup["bob"], worker, gpus=[0])
    any_gpu = await submit(deps, setup["bob"], worker, gpu_count=1)
    assert [job["queue_position"] for job in (both, one, any_gpu)] == [1, 2, 3]
    await end(deps, worker, busy)
    both = await job_of(deps, both)
    assert (both["state"], both["gpu_indices"], both["gpus"]) == ("running", [1, 0], [1, 0])
    assert visible_devices(deps, both) == "GPU-1,GPU-0"
    assert [(await job_of(deps, job))["state"] for job in (one, any_gpu)] == ["queued", "queued"]
    await end(deps, worker, both)
    assert [(await job_of(deps, job))["gpu_indices"] for job in (one, any_gpu)] == [[0], [1]]

async def test_waiting_job_for_any_gpus_holds_back_later_jobs(
    deps: Deps, setup: dict[str, Any], worker: str
) -> None:
    busy = await submit(deps, setup["alice"], worker, gpus=[0])
    any_two = await submit(deps, setup["alice"], worker, gpu_count=2)
    targeted = await submit(deps, setup["bob"], worker, gpus=[1])
    assert (any_two["state"], targeted["state"]) == ("queued", "queued")  # although GPU 1 is free
    await end(deps, worker, busy)
    assert (await job_of(deps, any_two))["gpu_indices"] == [0, 1]
    assert (await job_of(deps, targeted))["state"] == "queued"

def test_queue_without_exact_gpus_claims_as_before() -> None:
    def old_claims(free: list[int], pending: list[PendingRequest]) -> dict[str, tuple[int, ...]]:
        """The claim loop of the server before ``gpus`` existed."""
        claimed: dict[str, tuple[int, ...]] = {}
        gpu_blocked = False
        for request in pending:
            if request.gpu_count > 0 and (gpu_blocked or request.gpu_count > len(free)):
                gpu_blocked = True
                continue
            claimed[request.job_id] = tuple(free[: request.gpu_count])
            free = free[request.gpu_count:]
        return claimed

    rng = random.Random(1)
    for _ in range(300):
        free = sorted(rng.sample(range(6), rng.randint(0, 6)))
        pending = [PendingRequest(str(n), rng.randint(0, 4), None) for n in range(rng.randint(0, 7))]
        assert claims(free, pending) == old_claims(free, pending)

# ── Projection ────────────────────────────────────────────────────────

def simulate(
    gpus: int, running: list[RunningClaim], pending: list[PendingRequest]
) -> dict[str, tuple[float, tuple[int, ...]]]:
    """Start and GPUs of every job that starts, from the queue rule applied whenever a job ends."""
    ends = [(claim.started_at + (claim.expected_seconds or 0), claim.gpu_indices) for claim in running]
    waiting = list(pending)
    started: dict[str, tuple[float, tuple[int, ...]]] = {}
    now = NOW
    while True:
        ends = [entry for entry in ends if entry[0] > now]
        used = {index for _, indices in ends for index in indices}
        claimed = claims(set(range(gpus)) - used, waiting)
        for request in waiting:
            if request.job_id in claimed:
                started[request.job_id] = (now, claimed[request.job_id])
                ends.append((now + (request.expected_seconds or 0), claimed[request.job_id]))
        waiting = [request for request in waiting if request.job_id not in claimed]
        if not ends:
            return started
        now = min(time for time, _ in ends)

def test_projection_gives_the_start_times_of_the_queue_rule() -> None:
    rng = random.Random(20261226)
    outcomes = {"waited": 0, "blocked": 0}
    for _ in range(1500):
        gpus = rng.randint(1, 4)
        running, idle = [], list(range(gpus))
        while idle and rng.random() < 0.6:
            held = tuple(rng.sample(idle, rng.randint(1, len(idle))))
            idle = [index for index in idle if index not in held]
            running.append(RunningClaim(f"r{len(running)}", held, NOW - 5, 5 + rng.randint(1, 9)))
        pending = []
        for number in range(rng.randint(1, 7)):
            targets: tuple[int | None, ...] | None = None
            count = rng.choice([0, 1, 1, 2, rng.randint(1, gpus + 1)])
            if rng.random() < 0.6:
                targets = tuple(rng.sample(range(gpus), rng.randint(1, gpus)))
                if rng.random() < 0.1:
                    targets = (*targets[:-1], None)  # this GPU is no longer reported
                count = len(targets)
            pending.append(PendingRequest(f"p{number}", count, rng.randint(1, 9), targets))
        placements = project(NOW, Resources(True, tuple(range(gpus))), running, pending)
        projected = {
            request.job_id: (placements[request.job_id].start, placements[request.job_id].gpu_indices)
            for request in pending if not placements[request.job_id].blocked
        }
        assert projected == simulate(gpus, running, pending), (gpus, running, pending)
        outcomes["waited"] += sum(start > NOW for start, _ in projected.values())
        outcomes["blocked"] += len(pending) - len(projected)
    assert min(outcomes.values()) > 200  # the queues cover both cases

def test_new_job_hints_use_the_best_single_gpu() -> None:
    three = Resources(True, (0, 1, 2))
    running = [RunningClaim("r", (0, 1, 2), NOW, 100)]
    pending = [PendingRequest("a", 1, 300, (0,)), PendingRequest("b", 2, 50, (1, 2))]
    starts = {
        gpus: (hint.tail_start, hint.head_start)
        for gpus in ((0,), (1,), (0, 1), (0, 1, 2))
        for hint in [new_job(NOW, three, running, pending, gpus)]
    }
    assert starts == {
        (0,): (NOW + 400, NOW + 100), (1,): (NOW + 150, NOW + 100),
        (0, 1): (NOW + 150, NOW + 100), (0, 1, 2): (NOW + 150, NOW + 100),
    }
    # A GPU that is reserved for a job that cannot start is no option, the others are.
    pending = [PendingRequest("gone", 2, 10, (0, None))]
    assert new_job(NOW, three, running, pending, (0,)).tail_start is None
    assert new_job(NOW, three, running, pending, (0, 1)).tail_start == NOW + 100

async def test_preview_and_eta_use_the_queue_rule(deps: Deps, setup: dict[str, Any], worker: str) -> None:
    alice, bob = setup["alice"], setup["bob"]
    await submit(deps, alice, worker, gpus=[0], expected_seconds=100)
    await submit(deps, alice, worker, gpus=[1], expected_seconds=500)
    a = await submit(deps, alice, worker, gpus=[0], expected_seconds=300)
    b = await submit(deps, bob, worker, gpus=[1], expected_seconds=50)
    c = await submit(deps, bob, worker, gpus=[0], expected_seconds=20)
    now = deps.clock()
    board = await queue_service.get_board(deps, principal(bob), worker)
    assert {e["job_id"]: e["eta_start"] for e in board["entries"] if e["state"] == "queued"} == {
        a["id"]: now + 100, b["id"]: now + 500, c["id"]: now + 400,
    }
    preview = await queue_service.preview_move(deps, principal(bob), worker, job_id=c["id"], to_position=1)
    assert {impact["job_id"]: impact["delay_seconds"] for impact in preview["impacts"]} == {
        a["id"]: 20, c["id"]: -300,
    }

# ── GPU identity ──────────────────────────────────────────────────────

def numbered(*uuids: int) -> list[dict[str, Any]]:
    """The GPUs ``GPU-<n>`` in this order as indices 0, 1, ..."""
    return [{**gpu(index), "uuid": f"GPU-{uuid}"} for index, uuid in enumerate(uuids)]

async def test_the_uuid_decides_when_gpus_are_renumbered(deps: Deps, setup: dict[str, Any], worker: str) -> None:
    busy = await submit(deps, setup["alice"], worker, gpus=[1])
    waiting = await submit(deps, setup["alice"], worker, gpus=[1])
    row = await jobs_repo.get_job(deps.db, busy["id"])
    assert row is not None and await dispatch.apply_result(deps, row, finished(0))
    await set_gpus(deps, worker, numbered(1, 0))
    await dispatch.dispatch_worker(deps, worker)
    await launched(deps)
    waiting = await job_of(deps, waiting)
    assert (waiting["state"], waiting["gpus"], waiting["gpu_indices"]) == ("running", [0], [0])
    assert visible_devices(deps, waiting) == "GPU-1"

async def test_job_for_a_vanished_gpu_stays_queued(
    deps: Deps, control: httpx.AsyncClient, setup: dict[str, Any], worker: str
) -> None:
    await set_gpus(deps, worker, numbered(0, 1, 2))
    busy = await submit(deps, setup["alice"], worker, gpus=[2])
    waiting = await submit(deps, setup["alice"], worker, gpus=[2, 0])
    await set_gpus(deps, worker, numbered(0, 1))
    await end(deps, worker, busy)
    assert ((await job_of(deps, waiting))["state"], (await job_of(deps, waiting))["gpus"]) == ("queued", [None, 0])
    behind = await submit(deps, setup["bob"], worker, gpus=[0])
    other = await submit(deps, setup["bob"], worker, gpus=[1])
    assert (behind["state"], other["state"]) == ("queued", "running")
    (entry,) = (await control.get("/api/v1/board")).json()["workers"]
    jobs = {job["job_id"]: job for job in entry["jobs"]}
    assert (jobs[waiting["id"]]["gpus"], jobs[waiting["id"]]["gpu_indices"]) == ([None, 0], [])
    assert [hint["new_job"]["tail_start"] is None for hint in entry["gpus"]] == [True, False]

async def test_unlaunched_job_is_claimed_again_after_renumbering(
    deps: Deps, setup: dict[str, Any], worker: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The claim names indices. A worker can restart with other ones before the job is launched."""
    monkeypatch.setattr(dispatch, "start_launches", lambda *args: None)
    job = await submit(deps, setup["alice"], worker, gpus=[1])
    assert (job["state"], job["gpu_indices"]) == ("starting", [1])
    monkeypatch.undo()
    await set_gpus(deps, worker, numbered(1, 0))
    dispatch.start_launches(deps, worker, [job["id"]])
    await launched(deps)
    assert ((await job_of(deps, job))["state"], (await job_of(deps, job))["queue_position"]) == ("queued", 1)
    await dispatch.dispatch_worker(deps, worker)
    await launched(deps)
    assert (await job_of(deps, job))["gpu_indices"] == [0] and visible_devices(deps, job) == "GPU-1"

# ── Requests ──────────────────────────────────────────────────────────

@pytest.mark.parametrize(("fields", "code"), [
    ({"gpus": []}, "INVALID_GPUS"),
    ({"gpus": [1, 1]}, "INVALID_GPUS"),
    ({"gpus": [0, 1], "gpu_count": 1}, "INVALID_GPUS"),
    ({"gpus": [0], "gpu_count": 0}, "INVALID_GPUS"),
    ({"gpus": [0, 7]}, "UNKNOWN_GPU"),
    ({"gpus": [2]}, "UNKNOWN_GPU"),  # reported without a UUID
    ({"min_vram_gb": 24}, "INVALID_REQUIREMENTS"),
    ({"gpu_count": 1, "min_vram_gb": 0}, None),
    ({"min_ram_gb": -1}, None),
])
async def test_invalid_submissions(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any], worker: str,
    fields: dict[str, Any], code: str | None,
) -> None:
    await set_gpus(deps, worker, [gpu(0), gpu(1), {**gpu(2), "uuid": None}])
    _, token = await identities.api_key(setup["alice"])
    response = await control.post(
        JOBS, headers=bearer(token), json={"worker_id": worker, "name": "x", "command": "true", **fields}
    )
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert (detail["code"] if isinstance(detail, dict) else None) == code
    if code == "UNKNOWN_GPU":
        assert detail["message"].endswith("available: 0, 1")
    assert await jobs_repo.list_worker_jobs(deps.db, worker, ("queued", "starting", "running")) == []

@pytest.mark.parametrize("name", jobs_service.MINIMUMS)
def test_minimums_are_finite(name: str) -> None:
    """An infinite one could not be sent as JSON and would break the board for everyone."""
    with pytest.raises(ValidationError):
        jobs_service.JobCreate(worker_id="w", name="x", command="true", gpu_count=1, **{name: float("inf")})
    with pytest.raises(ValidationError):
        jobs_service.JobUpdate(**{name: float("inf")})

def test_digest_without_new_fields_is_unchanged() -> None:
    """Literals from the server before ``gpus`` and the minimums existed."""
    plain = {"worker_id": "w1", "name": "train", "command": "python train.py"}
    full = {**plain, "gpu_count": 2, "cwd": "/data/x", "expected_seconds": 3600, "priority": "high",
            "storages": ["datasets"], "submission_key": "k", "recipient": "r"}

    def digest(**fields: Any) -> str:
        return jobs_service.JobCreate(**fields).digest()

    assert digest(**plain) == "e4dc1947ffc03700d6ad6ec29370106017647bcc6d17c27e9496c20caf0ac80c"
    assert digest(**full) == "186739178d79ac0228eda376bf603442636ac20289ed4830b58052135c1a9ca7"
    assert digest(**plain, gpus=None, min_cpus=None) == digest(**plain)
    assert digest(**full, gpus=[0, 1]) == digest(**{**full, "gpu_count": 2}, gpus=[0, 1])
    different = [
        digest(**plain, **fields)
        for fields in ({}, {"gpu_count": 2}, {"gpus": [0, 1]}, {"gpus": [1, 0]}, {"min_ram_gb": 8}, {"min_cpus": 8})
    ]
    assert len(set(different)) == len(different)

async def test_replay_of_a_job_for_exact_gpus(deps: Deps, setup: dict[str, Any], worker: str) -> None:
    job = await submit(deps, setup["alice"], worker, gpus=[1], submission_key="k")
    await set_gpus(deps, worker, [gpu(0)])  # the replay finds the job, although GPU 1 is gone
    assert (await submit(deps, setup["alice"], worker, gpus=[1], gpu_count=1, submission_key="k"))["id"] == job["id"]
    with pytest.raises(ApiError) as conflict:
        await submit(deps, setup["alice"], worker, gpus=[0], submission_key="k")
    assert conflict.value.detail["code"] == "IDEMPOTENCY_CONFLICT"

# ── Edits ─────────────────────────────────────────────────────────────

async def test_new_targets_move_the_job_to_the_tail(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any], worker: str
) -> None:
    _, token = await identities.api_key(setup["alice"])
    busy = await submit(deps, setup["bob"], worker, gpus=[0, 1])
    job = await submit(deps, setup["alice"], worker, gpu_count=1)
    others = [await submit(deps, setup["bob"], worker, gpus=[index]) for index in (0, 1)]

    async def patch(body: dict[str, Any]) -> tuple[dict[str, Any], int]:
        """The new view, and by how much the queue revision grew."""
        before = await queue_repo.get_revision(deps.db, worker)
        response = await control.patch(f"{JOBS}/{job['id']}", headers=bearer(token), json=body)
        assert response.status_code == 200, response.text
        return response.json(), await queue_repo.get_revision(deps.db, worker) - before

    async def positions() -> list[int]:
        return [(await job_of(deps, entry))["queue_position"] for entry in (job, *others)]

    view, grew = await patch({"gpus": None})  # it takes any GPUs already
    assert (view["queue_position"], view["gpus"], grew) == (1, None, 0)
    view, grew = await patch({"gpus": [1, 0], "name": "both"})
    assert (view["gpus"], view["gpu_count"], view["name"], grew) == ([1, 0], 2, "both", 1)
    assert await positions() == [3, 1, 2]
    await jobs_service.stop_job(deps, principal(setup["bob"]), others[0]["id"], None)
    others[0] = await submit(deps, setup["bob"], worker, gpus=[0])
    assert await positions() == [2, 3, 1]
    view, grew = await patch({"gpus": [1, 0]})
    assert (view["queue_position"], grew) == (2, 0)
    view, grew = await patch({"gpus": None})
    assert (view["gpus"], view["gpu_count"], view["queue_position"], grew) == (None, 2, 3, 1)

    await jobs_service.stop_job(deps, principal(setup["bob"]), others[0]["id"], None)
    await end(deps, worker, busy)  # GPU 1 goes to the other job, and any two GPUs are not free
    view, _ = await patch({"gpus": [0]})
    assert view["state"] in ("starting", "running") and view["gpu_indices"] == [0]  # dispatched at once

@pytest.mark.parametrize(("body", "code"), [
    ({"gpus": [0, 0]}, "INVALID_GPUS"), ({"gpus": []}, "INVALID_GPUS"), ({"gpus": [5]}, "UNKNOWN_GPU"),
    ({"name": None}, "INVALID_UPDATE"),
])
async def test_invalid_edits_of_a_queued_job(
    deps: Deps, setup: dict[str, Any], worker: str, body: dict[str, Any], code: str
) -> None:
    await submit(deps, setup["alice"], worker, gpus=[0])
    job = await submit(deps, setup["alice"], worker, gpus=[0])
    with pytest.raises(ApiError) as error:
        await jobs_service.update_job(deps, principal(setup["alice"]), job["id"], jobs_service.JobUpdate(**body))
    assert (error.value.status_code, error.value.detail["code"]) == (422, code)
    assert await job_of(deps, job) == job

async def test_edits_of_started_cpu_and_ended_jobs(deps: Deps, setup: dict[str, Any], worker: str) -> None:
    alice = principal(setup["alice"])

    async def patch(job: dict[str, Any], **body: Any) -> dict[str, Any] | tuple[int, str]:
        try:
            return await jobs_service.update_job(deps, alice, job["id"], jobs_service.JobUpdate(**body))
        except ApiError as error:
            return error.status_code, error.detail["code"]

    running = await submit(deps, setup["alice"], worker, gpus=[0], min_vram_gb=24, min_ram_gb=16)
    assert await patch(running, gpus=[1]) == (409, "JOB_NOT_QUEUED")
    assert await patch(running, gpus=None) == (409, "JOB_NOT_QUEUED")
    assert await patch(running, min_ram_gb=8, name="x") == (409, "JOB_NOT_QUEUED")
    view = await patch(running, min_vram_gb=None, min_cpus=2.5)
    assert isinstance(view, dict)
    assert (view["min_vram_gb"], view["min_ram_gb"], view["min_cpus"]) == (None, 16, 2.5)

    cpu = await submit(deps, setup["alice"], worker)
    assert await patch(cpu, min_vram_gb=8) == (422, "INVALID_REQUIREMENTS")
    await deps.db.execute("UPDATE jobs SET state='queued', queue_position=1 WHERE id=?", (cpu["id"],))
    assert await patch(cpu, gpus=[1]) == (422, "INVALID_GPUS")

    await end(deps, worker, running)
    assert await patch(running, min_cpus=1) == (409, "JOB_NOT_QUEUED")

# ── Visibility ────────────────────────────────────────────────────────

async def test_requests_are_visible_to_everyone_who_sees_the_queue(
    deps: Deps, control: httpx.AsyncClient, identities: Identities, setup: dict[str, Any], worker: str
) -> None:
    minimums = {"min_vram_gb": 24, "min_ram_gb": 64.5, "min_cpus": 8}
    running = await submit(deps, setup["alice"], worker, gpus=[1, 0], **minimums)
    queued = await submit(deps, setup["alice"], worker, gpus=[1], **minimums)
    plain = await submit(deps, setup["alice"], worker, gpu_count=1)
    _, token = await identities.api_key(setup["bob"])
    entries = (await control.get(f"/api/v1/workers/{worker}/queue", headers=bearer(token))).json()["entries"]
    (public,) = (await control.get("/api/v1/board")).json()["workers"]
    for jobs in (entries, public["jobs"]):
        assert [job["job_id"] for job in jobs] == [running["id"], queued["id"], plain["id"]]
        assert [job["gpus"] for job in jobs] == [[1, 0], [1], None]
        assert [{name: job[name] for name in minimums} for job in jobs] == [
            minimums, minimums, dict.fromkeys(minimums),
        ]
        assert not any("command" in job or job["mine"] for job in jobs)

# ── Other jobs on the same GPUs ───────────────────────────────────────

async def test_idle_job_yields_only_to_a_job_that_can_use_its_gpu(
    deps: Deps, clock: FakeClock, setup: dict[str, Any], worker: str
) -> None:
    idle = await submit(deps, setup["alice"], worker, gpus=[0])
    working = await submit(deps, setup["alice"], worker, gpus=[1])
    for job in (idle, working):
        script_runner(deps, "probe", RUNNING, job["id"])
    script_runner(deps, "stop", finished(None, "gpu_idle_timeout"), idle["id"])
    await set_gpus(deps, worker, [gpu(0), gpu(1, util=90.0, procs=1, busy=True)])
    await submit(deps, setup["bob"], worker, gpus=[1])
    await reconcile.reconcile_once(deps)
    clock.advance(700)
    await reconcile.reconcile_once(deps)
    assert (await job_of(deps, idle))["state"] == "running"
    await submit(deps, setup["bob"], worker, gpus=[0])
    await reconcile.reconcile_once(deps)
    assert (await job_of(deps, idle))["stop_reason"] == "gpu_idle_timeout"

@pytest.fixture
async def machine(deps: Deps, setup: dict[str, Any]) -> dict[str, str]:  # noqa: F811
    """Alice's personal worker and her pool worker with the same three GPUs."""
    group = await groups_repo.get_personal_group(deps.db, setup["alice"]["id"])
    assert group is not None
    ids = {
        kind: await add_worker(
            deps, group_id=group["id"], kind=kind, owner=setup["alice"]["id"], gpus=3, name=kind
        )
        for kind in ("personal", "pool")
    }
    await deps.db.execute("UPDATE workers SET machine_id_hash='m'")
    await deps.db.execute("INSERT INTO storages (id, name, description, created_at) VALUES ('s', 'sets', '', 1)")
    await deps.db.execute(
        "INSERT INTO worker_storages (worker_id, storage_id, path, observed_at) VALUES (?, 's', '/data/sets', 1)",
        (ids["pool"],),
    )
    script_runner(deps, "launch", RUNNING)
    script_runner(deps, "stop", RUNNING)
    return ids

async def preempted(deps: Deps, jobs: list[dict[str, Any]]) -> list[bool]:
    await asyncio.gather(*reconcile._background_stop_tasks)
    views = [await job_of(deps, job) for job in jobs]
    assert all(view["stop_reason"] in (None, "preempted") for view in views)
    return [view["state"] == "stopping" for view in views]

async def test_personal_job_preempts_only_pool_jobs_on_its_gpus(
    deps: Deps, setup: dict[str, Any], machine: dict[str, str]
) -> None:
    guests = [
        await submit(deps, setup["alice"], machine["pool"], gpus=[index], storages=["sets"]) for index in (0, 1)
    ]
    assert [job["gpu_indices"] for job in guests] == [[0], [1]]
    free = await submit(deps, setup["alice"], machine["personal"], gpus=[2])
    assert free["state"] == "running" and await preempted(deps, guests) == [False, False]
    mine = await submit(deps, setup["alice"], machine["personal"], gpus=[1])
    assert mine["state"] == "queued" and await preempted(deps, guests) == [False, True]

async def test_no_pool_job_is_preempted_for_a_job_behind_a_waiting_one(
    deps: Deps, setup: dict[str, Any], machine: dict[str, str]
) -> None:
    alice, personal = setup["alice"], machine["personal"]
    guest = await submit(deps, alice, machine["pool"], gpus=[0], storages=["sets"])
    await submit(deps, alice, personal, gpus=[2])
    # It waits for GPU 2, so ending the pool job on GPU 0 would not start it or the jobs behind it.
    await submit(deps, alice, personal, gpus=[0, 2])
    await submit(deps, alice, personal, gpus=[0])
    assert await preempted(deps, [guest]) == [False]
    await submit(deps, alice, personal, gpu_count=2)
    assert await preempted(deps, [guest]) == [False]

async def test_any_gpu_job_preempts_pool_jobs_on_gpus_nobody_ahead_waits_for(
    deps: Deps, setup: dict[str, Any], machine: dict[str, str]
) -> None:
    alice, personal = setup["alice"], machine["personal"]
    guests = [await submit(deps, alice, machine["pool"], gpus=[index], storages=["sets"]) for index in (0, 1)]
    await submit(deps, alice, personal, gpus=[2])
    await submit(deps, alice, personal, gpus=[0, 2])
    await submit(deps, alice, personal, gpu_count=1)
    assert await preempted(deps, guests) == [False, True]
