"""Job board: per-GPU projection (pure) and ``GET /api/v1/board`` (CONTRACTS §4.4)."""

from __future__ import annotations

from typing import Any

import httpx

from conftest import Identities, bearer
from test_jobs_queue import (  # noqa: F401  (fixtures used by name)
    RUNNING,
    add_worker,
    gpu,
    runner_asset,
    script_runner,
    set_gpus,
    setup,
    submit,
)
from wh_server.deps import Deps
from wh_server.repos import groups as groups_repo
from wh_server.services.board_projection import (
    Placement,
    PendingRequest,
    Resources,
    RunningClaim,
    new_job,
    nominal_gb,
    project,
    start_delays,
    vram_class,
)

NOW = 100_000.0
H = 3600.0
TWO = Resources(True, (0, 1))

# ── Pure projection ───────────────────────────────────────────────────

def test_single_running_job() -> None:
    placements = project(NOW, TWO, [RunningClaim("r", (1,), NOW - 600, 1800)], [])
    assert placements == {"r": Placement(NOW - 600, NOW + 1200, False, False, (1,))}

def test_fifo_head_of_line_blocking() -> None:
    running = [RunningClaim("r", (0,), NOW - 100, 400)]  # GPU 0 frees at NOW+300
    pending = [PendingRequest("a", 2, 100), PendingRequest("b", 1, 50), PendingRequest("c", 1, 10)]
    p = project(NOW, TWO, running, pending)
    # a needs both GPUs and waits for GPU 0; b and c may not overtake a although GPU 1 is idle
    assert (p["a"].start, p["a"].end, p["a"].gpu_indices) == (NOW + 300, NOW + 400, (0, 1))
    assert (p["b"].start, p["b"].gpu_indices) == (NOW + 400, (0,))
    assert (p["c"].start, p["c"].gpu_indices) == (NOW + 400, (1,))
    assert not any(p[j].start_assumed or p[j].end_assumed for j in "abc")

def test_cpu_jobs_wait_for_no_gpu_job() -> None:
    running = [RunningClaim("r", (0, 1), NOW, 300)]
    p = project(NOW, TWO, running, [PendingRequest("a", 1, 100), PendingRequest("cpu", 0, 50), PendingRequest("b", 1, 10)])
    assert (p["cpu"].start, p["cpu"].end, p["cpu"].start_assumed) == (NOW, NOW + 50, False)
    assert p["b"].start == NOW + 300
    never_fits = project(NOW, TWO, [], [PendingRequest("big", 3, 10), PendingRequest("cpu", 0, 50)])
    assert never_fits["big"].blocked and not never_fits["cpu"].blocked

def test_nothing_starts_before_a_pending_update() -> None:
    held = Resources(True, (0, 1), held=True)
    running = [RunningClaim("gpu", (0,), NOW, 300), RunningClaim("cpu", (), NOW, 500)]
    p = project(NOW, held, running, [PendingRequest("a", 1, 100), PendingRequest("c", 0, 50)])
    assert [(p[j].start, p[j].start_assumed, p[j].end_assumed) for j in "ac"] == [(NOW + 500, True, True)] * 2
    assert project(NOW, held, [], [PendingRequest("a", 1, 100)])["a"].start == NOW

def test_multi_gpu_job_spans_its_gpus() -> None:
    four = Resources(True, (0, 1, 2, 3))
    running = [RunningClaim("r", (0, 2), NOW, 100)]
    p = project(NOW, four, running, [PendingRequest("w", 3, 50)])
    assert p["r"].gpu_indices == (0, 2)
    assert p["w"].start == NOW + 100 and p["w"].gpu_indices == (0, 1, 2)

def test_unknown_durations_are_assumed_and_propagate() -> None:
    one = Resources(True, (0,))
    running = [RunningClaim("r", (0,), NOW - 10, None)]
    pending = [PendingRequest("a", 1, 100), PendingRequest("b", 1, None)]
    p = project(NOW, one, running, pending)
    assert p["r"].end == NOW + H and p["r"].end_assumed and not p["r"].start_assumed
    assert p["a"].start == NOW + H and p["a"].start_assumed and p["a"].end_assumed
    assert p["b"].start == NOW + H + 100 and p["b"].end == NOW + 2 * H + 100 and p["b"].start_assumed
    # a known head on a free GPU stays exact, an unknown duration only flags its end
    q = project(NOW, one, [], [PendingRequest("x", 1, None), PendingRequest("y", 1, 5)])
    assert (q["x"].start_assumed, q["x"].end_assumed) == (False, True)
    assert q["y"].start == NOW + H and q["y"].start_assumed

def test_external_busy_gpu_frees_after_assumed_seconds() -> None:
    busy = Resources(True, (0, 1), frozenset({0}))
    p = project(NOW, busy, [], [PendingRequest("a", 1, 10), PendingRequest("b", 2, 10)])
    assert p["a"].start == NOW and p["a"].gpu_indices == (1,) and not p["a"].start_assumed
    assert p["b"].start == NOW + H and p["b"].start_assumed and p["b"].gpu_indices == (0, 1)

def test_past_due_running_job_ends_assumed() -> None:
    p = project(NOW, TWO, [RunningClaim("r", (0, 1), NOW - 5000, 1000)], [PendingRequest("a", 1, 10)])
    assert p["r"].start == NOW - 5000 and p["r"].end == NOW + H and p["r"].end_assumed
    assert p["a"].start == NOW + H and p["a"].start_assumed

def test_jobs_crossing_midnight_and_horizon_are_not_split() -> None:
    long = 3 * 86400.0
    p = project(NOW, Resources(True, (0,)), [], [PendingRequest("a", 1, long), PendingRequest("b", 1, 9 * 86400)])
    assert (p["a"].start, p["a"].end) == (NOW, NOW + long)
    assert p["b"].start == NOW + long and p["b"].end == NOW + 12 * 86400  # beyond the 7 d horizon, still returned

def test_unprojectable_jobs_are_blocked_at_now() -> None:
    offline = project(NOW, Resources(False, (0,)), [], [PendingRequest("a", 1, 10)])
    assert offline["a"] == Placement(NOW, NOW + 10, True, True, (), blocked=True)
    too_big = project(NOW, TWO, [], [PendingRequest("a", 3, 10), PendingRequest("b", 1, None)])
    assert too_big["a"].blocked and too_big["b"].blocked and too_big["b"].end == NOW + H

def test_new_job_tail_and_head() -> None:
    one = Resources(True, (0,))
    running = [RunningClaim("r", (0,), NOW, 100)]
    pending = [PendingRequest("a", 1, 200), PendingRequest("b", 1, 300)]
    job = new_job(NOW, one, running, pending)
    assert (job.tail_start, job.head_start, job.assumed) == (NOW + 600, NOW + 100, False)
    unknown = new_job(NOW, one, running, [PendingRequest("a", 1, None)])
    assert (unknown.tail_start, unknown.head_start, unknown.assumed) == (NOW + 100 + H, NOW + 100, True)
    assert new_job(NOW, Resources(False, (0,)), [], []).tail_start is None

def test_new_job_restricted_to_a_gpu_class() -> None:
    # mixed worker: GPU 0 small and idle, GPU 1 large and busy until NOW+500
    running = [RunningClaim("r", (1,), NOW, 500)]
    small = new_job(NOW, TWO, running, [], (0,))
    large = new_job(NOW, TWO, running, [], (1,))
    assert (small.tail_start, small.head_start, small.assumed) == (NOW, NOW, False)
    assert (large.tail_start, large.head_start, large.assumed) == (NOW + 500, NOW + 500, False)
    # the FIFO still runs on every GPU: a queued small job takes GPU 0 first
    queued = [PendingRequest("a", 1, 300)]
    small_behind = new_job(NOW, TWO, running, queued, (0,))
    assert (small_behind.tail_start, small_behind.head_start) == (NOW + 300, NOW)
    # a class without GPUs on an online worker is unprojectable
    assert new_job(NOW, TWO, running, [], (7,)).tail_start is None

def test_start_delays_skip_blocked() -> None:
    a = Placement(NOW, NOW + 1, False, False, (0,))
    later = Placement(NOW + 5, NOW + 6, False, False, (0,))
    blocked = Placement(NOW, NOW, True, True, (), blocked=True)
    assert start_delays({"a": a, "b": a}, {"a": later, "b": blocked}, ["a", "b"]) == {"a": 5.0}

def test_vram_class_uses_nominal_size() -> None:
    # real memory_total_mb reports: 3060/A2000, 4090, 3090/L4, A6000 Ada, A6000, A100 80GB, PRO 6000 Blackwell
    reported = (12282, 24564, 24576, 48935, 49140, 81920, 97887)
    assert [nominal_gb(mb) for mb in reported] == [12, 24, 24, 48, 48, 80, 96]
    assert [vram_class(mb) for mb in reported] == ["<24", ">=24", ">=24", ">=48", ">=48", ">=80", ">=80"]
    # rounding boundary: 23.5 GiB is nominally 24, just below is 23
    assert (vram_class(23.5 * 1024), vram_class(23.5 * 1024 - 1)) == (">=24", "<24")
    assert (nominal_gb(None), nominal_gb(0), vram_class(None)) == (None, None, "<24")

# ── Route ─────────────────────────────────────────────────────────────

async def _board(control: httpx.AsyncClient, headers: dict[str, str] | None = None) -> dict[str, Any]:
    response = await control.get("/api/v1/board", headers=headers or {})
    assert response.status_code == 200, response.text
    return response.json()

def _worker(board: dict[str, Any], worker_id: str) -> dict[str, Any]:
    return next(w for w in board["workers"] if w["id"] == worker_id)

async def _two_workers(deps: Deps, setup: dict[str, Any]) -> tuple[str, str]:
    alice = setup["alice"]
    shared = await add_worker(deps, group_id=setup["shared"], gpus=1, name="shared1")
    personal = await groups_repo.get_personal_group(deps.db, alice["id"])
    private = await add_worker(deps, group_id=personal["id"], kind="personal", owner=alice["id"],
                               gpus=1, name="laptop")
    script_runner(deps, "launch", RUNNING)
    await submit(deps, alice, shared, gpu_count=1, expected_seconds=100)
    await submit(deps, setup["bob"], shared, gpu_count=1, expected_seconds=200, priority="high")
    await submit(deps, alice, private, gpu_count=1)
    return shared, private

async def test_anonymous_board_shows_shared_only(deps: Deps, control: httpx.AsyncClient,
                                                 setup: dict[str, Any]) -> None:
    shared, _ = await _two_workers(deps, setup)
    board = await _board(control)
    assert board["generated_at"] == deps.clock()
    assert (board["assumed_seconds"], board["horizon_seconds"]) == (3600, 604800)
    (worker,) = board["workers"]
    assert worker["id"] == shared and worker["group"]["name"] == "shared" and worker["can_reorder"] is False
    assert worker["gpus"][0] == {"index": 0, "uuid": "GPU-0", "name": "A100", "memory_total_mb": 81920,
                                 "memory_nominal_gb": 80, "vram_class": ">=80", "usable": False,
                                 "external_busy": False,
                                 "new_job": {"tail_start": worker["jobs"][1]["end"],
                                             "head_start": worker["jobs"][0]["end"], "assumed": False}}
    running, queued = worker["jobs"]
    now = deps.clock()
    assert running["state"] in ("starting", "running") and running["gpu_indices"] == [0]
    assert running["end"] == running["start"] + 100 and running["queue_position"] is None
    assert queued["owner"] == {"username": "bob"} and queued["priority"] == "high"
    assert (queued["queue_position"], queued["gpu_indices"]) == (1, [0])
    assert queued["start"] == running["end"] and queued["end"] == queued["start"] + 200
    assert not queued["start_assumed"] and not queued["end_assumed"]
    assert all(job["mine"] is False and "command" not in job for job in worker["jobs"])
    assert queued["delay"] == {"total_seconds": 0, "moved_ahead": []}
    assert worker["new_job"] == [{"gpu_name": "A100", "vram_class": ">=80", "tail_start": queued["end"],
                                  "head_start": running["end"], "assumed": False}]
    assert now <= running["end"]

async def test_signed_in_board_shows_visible_workers(deps: Deps, control: httpx.AsyncClient,
                                                     identities: Identities, setup: dict[str, Any]) -> None:
    shared, private = await _two_workers(deps, setup)
    session = await identities.web_session(setup["alice"])
    board = await _board(control, session.headers)
    assert {w["id"] for w in board["workers"]} == {shared, private}
    mine = _worker(board, private)
    assert mine["kind"] == "personal" and mine["can_reorder"] is True
    assert [job["mine"] for job in mine["jobs"]] == [True]
    assert mine["jobs"][0]["end_assumed"] is True and mine["jobs"][0]["expected_seconds"] is None
    on_shared = _worker(board, shared)
    assert on_shared["can_reorder"] is True
    assert [job["mine"] for job in on_shared["jobs"]] == [True, False]

    _, bob_token = await identities.api_key(setup["bob"])
    bob_board = await _board(control, bearer(bob_token))
    assert [w["id"] for w in bob_board["workers"]] == [shared]
    assert [job["mine"] for job in bob_board["workers"][0]["jobs"]] == [False, True]

    admin_board = await _board(control, bearer((await identities.api_key(setup["admin"]))[1]))
    assert _worker(admin_board, private)["can_reorder"] is True

async def test_invalid_credentials_are_anonymous(deps: Deps, control: httpx.AsyncClient,
                                                 setup: dict[str, Any]) -> None:
    shared, _ = await _two_workers(deps, setup)
    for headers in (bearer("whk_not-a-key"), {"Authorization": "Basic x"}, {"Cookie": "wh_session=stale"}):
        board = await _board(control, headers)
        assert [w["id"] for w in board["workers"]] == [shared]
        assert board["workers"][0]["can_reorder"] is False

async def test_delay_stats_aggregate_by_actor(deps: Deps, control: httpx.AsyncClient,
                                              identities: Identities, setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1)
    script_runner(deps, "launch", RUNNING)
    await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=100)
    a = await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=300, name="a")
    b = await submit(deps, setup["bob"], worker, gpu_count=1, expected_seconds=50, name="b")
    tokens = {name: (await identities.api_key(setup[name]))[1] for name in ("alice", "bob")}
    url = f"/api/v1/workers/{worker}/queue"

    async def move(actor: str, job_id: str) -> None:
        preview = await control.post(f"{url}/preview", headers=bearer(tokens[actor]),
                                     json={"job_id": job_id, "to_position": 1})
        assert preview.status_code == 200, preview.text
        commit = await control.post(f"{url}/commit", headers=bearer(tokens[actor]),
                                    json={"preview_id": preview.json()["preview_id"]})
        assert commit.status_code == 200, commit.text

    await move("bob", b["id"])    # a delayed 50 s by bob
    await move("alice", a["id"])  # b delayed 300 s by alice (a moves ahead again: no delay for a)
    await move("bob", b["id"])    # a delayed 50 s by bob again
    jobs = {job["job_id"]: job for job in _worker(await _board(control), worker)["jobs"]}
    assert jobs[a["id"]]["delay"] == {"total_seconds": 100,
                                      "moved_ahead": [{"username": "bob", "moves": 2, "delay_seconds": 100}]}
    assert jobs[b["id"]]["delay"] == {"total_seconds": 300,
                                      "moved_ahead": [{"username": "alice", "moves": 1, "delay_seconds": 300}]}

async def test_board_gpu_vram_classes_and_external_busy(deps: Deps, control: httpx.AsyncClient,
                                                        setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=0)
    sizes = (12282, 24564, 49140, 81920)
    gpus = [{**gpu(i), "memory_total_mb": size} for i, size in enumerate(sizes)]
    gpus[3] = {**gpus[3], "busy": True, "workload_process_count": 1}
    await set_gpus(deps, worker, gpus)
    entry = _worker(await _board(control), worker)
    assert [g["memory_nominal_gb"] for g in entry["gpus"]] == [12, 24, 48, 80]
    assert [g["vram_class"] for g in entry["gpus"]] == ["<24", ">=24", ">=48", ">=80"]
    assert [g["external_busy"] for g in entry["gpus"]] == [False, False, False, True]
    now = deps.clock()
    assert entry["new_job"] == [
        {"gpu_name": "A100", "vram_class": "<24", "tail_start": now, "head_start": now, "assumed": False},
        {"gpu_name": "A100", "vram_class": ">=24", "tail_start": now, "head_start": now, "assumed": False},
        {"gpu_name": "A100", "vram_class": ">=48", "tail_start": now, "head_start": now, "assumed": False},
        {"gpu_name": "A100", "vram_class": ">=80", "tail_start": now + 3600, "head_start": now + 3600,
         "assumed": True},
    ]

async def test_mixed_worker_new_job_per_gpu_class(deps: Deps, control: httpx.AsyncClient,
                                                  setup: dict[str, Any]) -> None:
    """KW61633-like worker: the large GPU runs a job, the small one is idle. The large class must
    not look free because of the small GPU."""
    worker = await add_worker(deps, group_id=setup["shared"], gpus=0)
    large = {**gpu(0), "name": "NVIDIA RTX PRO 5000 Blackwell", "memory_total_mb": 48935}
    small = {**gpu(1), "name": "NVIDIA RTX A2000 12GB", "memory_total_mb": 12282}
    await set_gpus(deps, worker, [large, small])
    script_runner(deps, "launch", RUNNING)
    await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=500)
    entry = _worker(await _board(control), worker)
    (running,) = entry["jobs"]
    assert running["gpu_indices"] == [0]
    now = deps.clock()
    assert entry["new_job"] == [
        {"gpu_name": "NVIDIA RTX PRO 5000 Blackwell", "vram_class": ">=48",
         "tail_start": running["end"], "head_start": running["end"], "assumed": False},
        {"gpu_name": "NVIDIA RTX A2000 12GB", "vram_class": "<24", "tail_start": now, "head_start": now,
         "assumed": False},
    ]
    assert running["end"] > now

async def test_identical_gpus_get_their_own_lane_projection(deps: Deps, control: httpx.AsyncClient,
                                                            setup: dict[str, Any]) -> None:
    """Two identical GPUs freeing at different times: each lane shows its own wait, the class entry
    (summary) the earliest."""
    worker = await add_worker(deps, group_id=setup["shared"], gpus=2)
    script_runner(deps, "launch", RUNNING)
    await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=500)
    await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=900)
    entry = _worker(await _board(control), worker)
    ends = {job["gpu_indices"][0]: job["end"] for job in entry["jobs"]}
    assert ends[0] < ends[1]
    assert [g["new_job"] for g in entry["gpus"]] == [
        {"tail_start": ends[0], "head_start": ends[0], "assumed": False},
        {"tail_start": ends[1], "head_start": ends[1], "assumed": False},
    ]
    assert entry["new_job"] == [{"gpu_name": "A100", "vram_class": ">=80", "tail_start": ends[0],
                                 "head_start": ends[0], "assumed": False}]

async def test_offline_worker_projects_queued_jobs_at_now(deps: Deps, control: httpx.AsyncClient,
                                                          setup: dict[str, Any]) -> None:
    worker = await add_worker(deps, group_id=setup["shared"], gpus=1, status="offline")
    await submit(deps, setup["alice"], worker, gpu_count=1, expected_seconds=60)
    entry = _worker(await _board(control), worker)
    (job,) = entry["jobs"]
    now = deps.clock()
    assert (job["start"], job["end"], job["gpu_indices"]) == (now, now + 60, [])
    assert job["start_assumed"] and job["end_assumed"]
    assert entry["new_job"] == [
        {"gpu_name": "A100", "vram_class": ">=80", "tail_start": None, "head_start": None, "assumed": True}]
