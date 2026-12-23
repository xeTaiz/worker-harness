"""Daemon side of image updates: what counts as work, the request marker and the report fields."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time

import pytest

from test_daemon_report import make_config, orchestrator, quiet_hardware, run_in_thread  # noqa: F401
from wh_test_helpers import WORKER_DIR

UPDATE_ID = "0a1b2c3d-0000-4000-8000-000000000001"
OTHER_ID = "0a1b2c3d-0000-4000-8000-000000000002"
RUNNER = "/var/lib/wh/harness/bin/wh_runner-0123456789ab.py"
JOBS = "/var/lib/wh/harness/jobs"
WRAPPER = "/.singularity.d/libs/fakeroot"
LISTENER = "tailcat serve --key=listener --allow=nodekey:1 no-auth-ssh,all -- wh-session /var/lib/wh/harness/sessions dome 1"

# The worker itself: pid → (parent, command line).
WORKER = {
    1: (0, "appinit"),
    10: (1, "/bin/bash /usr/local/bin/wh-entrypoint"),
    11: (10, "tailscaled --statedir=/x --tun=userspace-networking"),
    12: (10, "python3 /usr/local/lib/wh/wh_worker_daemon.py"),
    13: (12, "nvidia-smi -q -x"),
    14: (10, "uv cache prune"),
    20: (1, LISTENER),
}


def counts(daemon, extra: dict[int, tuple[int, str]], own_pid: int = 12) -> tuple[int, int]:
    table = {**WORKER, **extra}
    processes = {pid: daemon.Process(pid, ppid, pid, tuple(command.split(" "))) for pid, (ppid, command) in table.items()}
    work = daemon.find_work(processes, own_pid)
    return len(work.jobs), len(work.sessions)


@pytest.mark.parametrize(("extra", "expected"), [
    # Nothing but the worker itself, with an SSH listener that nobody uses.
    ({}, (0, 0)),
    # A job: the supervisor keeps the command line of `launch`. Its processes are not sessions.
    ({30: (1, f"python3 {RUNNER} launch {JOBS}/a"), 31: (30, f"/bin/bash {JOBS}/a/script.sh"), 32: (31, "python3 train.py")}, (1, 0)),
    # The launch command of the same job, still in the orchestrator's SSH session.
    ({30: (1, f"python3 {RUNNER} launch {JOBS}/a"), 40: (11, "tailscaled be-child ssh --cmd=x"),
      41: (40, f"python3 {RUNNER} launch {JOBS}/a")}, (1, 0)),
    ({30: (1, f"python3 {RUNNER} launch {JOBS}/a"), 35: (1, f"python3 {RUNNER} launch {JOBS}/b")}, (2, 0)),
    # Tailscale SSH: incubator, su or login directly below tailscaled.
    ({40: (11, "tailscaled be-child ssh --shell"), 41: (40, "-bash"), 42: (41, "vim")}, (0, 1)),
    ({40: (11, "/usr/bin/login -f root"), 45: (11, "su -l root")}, (0, 2)),
    # tailcat: every connection has one wh-session.
    ({50: (20, "bash /usr/local/bin/wh-session r dome 1"), 51: (50, "bash -l"), 55: (20, "bash /usr/local/bin/wh-session r x 1")}, (0, 2)),
    # Work that stayed after its session, also of a job whose supervisor was killed.
    ({60: (1, "tmux new -d"), 61: (60, "-bash"), 70: (1, "python3 train.py")}, (0, 2)),
    # `apptainer exec` into the instance: a person, or the update's own check.
    ({80: (0, "bash")}, (0, 1)),
    ({81: (0, "python3 - --activity")}, (0, 0)),
    # The entrypoint has ended or was killed: its children are not work, their sessions are.
    ({10: (1, "sleep 1"), 11: (1, "tailscaled --statedir=/x"), 12: (1, "python3 /usr/local/lib/wh/wh_worker_daemon.py")}, (0, 1)),
    ({11: (1, "tailscaled --statedir=/x"), 40: (11, "tailscaled be-child ssh --shell"), 45: (1, "tailscaled be-child ssh")}, (0, 2)),
    # --fakeroot without subordinate IDs: Apptainer wraps the entrypoint and every command.
    ({9: (1, f"/bin/sh {WRAPPER} -f x /.singularity.d/startscript"), 8: (1, "/.singularity.d/libs/faked"),
      10: (9, "/bin/bash /usr/local/bin/wh-entrypoint")}, (0, 0)),
    ({9: (1, f"/bin/sh {WRAPPER} -f x /.singularity.d/startscript"), 8: (1, "/.singularity.d/libs/faked"),
      10: (9, "/bin/bash /usr/local/bin/wh-entrypoint"), 80: (0, f"/bin/sh {WRAPPER} -f x /usr/bin/sleep"),
      81: (1, "/.singularity.d/libs/faked"), 82: (80, "/usr/bin/sleep 20")}, (0, 1)),
    # Only talks about a launch.
    ({40: (11, "tailscaled be-child ssh --cmd=x"), 41: (40, f"grep launch {RUNNER}")}, (0, 1)),
    # A listener that a user started for something else.
    ({90: (1, "tailcat serve 8080")}, (0, 1)),
])
def test_work_is_told_apart_from_the_worker(daemon, extra, expected):
    assert counts(daemon, extra) == expected


def test_check_from_the_host_does_not_count_itself(daemon):
    assert counts(daemon, {99: (0, "python3 - --activity")}, own_pid=99) == (0, 0)


def test_zombies_are_not_work(daemon):
    child = subprocess.Popen(["true"])
    try:
        deadline = time.monotonic() + 10
        while child.pid in daemon.read_processes() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert child.pid not in daemon.read_processes()
        assert os.path.exists(f"/proc/{child.pid}")
        assert daemon.read_processes()[os.getpid()].argv[0]
    finally:
        child.wait()


def test_activity_command_works_from_stdin_and_hides_control_characters(daemon):
    source = (WORKER_DIR / "daemon" / "wh_worker_daemon.py").read_bytes()
    output = subprocess.run([sys.executable, "-", "--activity"], input=source, capture_output=True, check=True).stdout.decode()
    assert output.splitlines()[0].startswith("jobs=")
    work = daemon.Work((), (daemon.Process(7, 1, 100, ("bash", "-c", "\x1b[2J\nx")),))
    first, second = daemon.describe_work(work).splitlines()
    assert first == "jobs=0 sessions=1"
    assert second.startswith("session pid=7 started=2") and second.endswith("command=bash -c  [2J x")


@pytest.fixture
def config(daemon, tmp_path, monkeypatch):
    update_dir = tmp_path / "update"
    update_dir.mkdir()
    config = make_config(daemon, tmp_path, update_dir=update_dir, start_id="start-1")
    config.harness_dir.mkdir(parents=True)
    monkeypatch.setattr(daemon, "current_work", lambda: daemon.Work((), ()))
    return config


def test_request_is_passed_to_the_launcher(daemon, config):
    marker = config.wh_dir / "update-requested"
    daemon.request_update(config, {"id": UPDATE_ID, "force": False}, daemon.boot_seconds())
    assert marker.read_text() == f"{UPDATE_ID}\n"
    daemon.request_update(config, {"id": UPDATE_ID, "force": True}, daemon.boot_seconds())
    assert marker.read_text() == f"{UPDATE_ID}\nforce\n"


def test_request_from_before_a_suspend_is_ignored(daemon, config):
    daemon.request_update(config, {"id": UPDATE_ID, "force": True}, daemon.boot_seconds() - 600)
    assert not (config.wh_dir / "update-requested").exists()


@pytest.mark.parametrize("status", ["installing", "failed", "succeeded"])
def test_known_update_is_not_requested_again(daemon, config, status):
    (config.update_dir / "result.json").write_text(json.dumps({"id": UPDATE_ID, "status": status, "message": ""}))
    daemon.request_update(config, {"id": UPDATE_ID, "force": True}, daemon.boot_seconds())
    assert not (config.wh_dir / "update-requested").exists()
    daemon.request_update(config, {"id": OTHER_ID, "force": False}, daemon.boot_seconds())
    assert (config.wh_dir / "update-requested").read_text() == f"{OTHER_ID}\n"


def test_work_blocks_a_request_unless_forced(daemon, config, monkeypatch):
    session = daemon.Process(7, 1, 1, ("tmux",))
    monkeypatch.setattr(daemon, "current_work", lambda: daemon.Work((), (session,)))
    daemon.request_update(config, {"id": UPDATE_ID, "force": False}, daemon.boot_seconds())
    assert not (config.wh_dir / "update-requested").exists()
    daemon.request_update(config, {"id": UPDATE_ID, "force": True}, daemon.boot_seconds())
    assert (config.wh_dir / "update-requested").exists()


@pytest.mark.parametrize("update", [None, "x", {}, {"id": 5}, {"id": "../x"}, {"id": UPDATE_ID + "\nforce"}])
def test_invalid_request_is_ignored(daemon, config, update):
    daemon.request_update(config, update, daemon.boot_seconds())
    assert not (config.wh_dir / "update-requested").exists()


@pytest.mark.parametrize("name", ["reported", "update-requested", "stop-requested"])
def test_directory_in_place_of_a_marker_does_not_block_it(daemon, config, name):
    marker = config.wh_dir / name
    (marker / "x").mkdir(parents=True)
    daemon.write_marker(marker, "content\n")
    assert marker.read_text() == "content\n"


def test_stop_request_works_with_a_directory_in_its_place(daemon, tmp_path, orchestrator, quiet_hardware):  # noqa: F811
    server = orchestrator((200, {"stop_requested": True}))
    config = make_config(daemon, tmp_path, registration_url=server.url, start_id="start-1")
    for name in ("reported", "stop-requested"):
        (config.wh_dir / name / "x").mkdir(parents=True)
    stop, thread, result = run_in_thread(daemon, config)
    thread.join(timeout=30)
    stop.set()
    assert result["code"] == 0
    assert (config.wh_dir / "stop-requested").is_file() and (config.wh_dir / "reported").read_text() == "start-1\n"


def test_result_from_the_launcher_is_checked_and_bounded(daemon, config):
    path = config.update_dir / "result.json"
    assert daemon.read_update_result(config.update_dir) is None
    path.write_text(json.dumps({"id": UPDATE_ID, "status": "failed", "message": "x" * 900}))
    assert daemon.read_update_result(config.update_dir) == {"id": UPDATE_ID, "status": "failed", "message": "x" * 500}
    for content in ("", "[]", json.dumps({"id": UPDATE_ID, "status": "done"}), json.dumps({"id": "x", "status": "failed"})):
        path.write_text(content)
        assert daemon.read_update_result(config.update_dir) is None


def test_image_revision(daemon, tmp_path):
    path = tmp_path / "revision"
    assert daemon.image_revision(path) is None
    path.write_text("\n")
    assert daemon.image_revision(path) is None
    path.write_text("a" * 40 + "-dirty\n")
    assert daemon.image_revision(path) == "a" * 40 + "-dirty"


def test_only_a_completed_report_is_proof_of_health(daemon, tmp_path, orchestrator, quiet_hardware, monkeypatch):  # noqa: F811
    update_dir = tmp_path / "update"
    update_dir.mkdir()
    server = orchestrator(
        (500, {}),
        (200, {"stop_requested": False, "update": {"id": UPDATE_ID, "force": True}}),
        (200, {"stop_requested": True, "update": None}),
    )
    monkeypatch.setattr(daemon, "heartbeat_interval", lambda response: 0)
    monkeypatch.setattr(daemon, "DEFAULT_HEARTBEAT_SECONDS", 0)
    seen = []
    post_report = daemon.post_report
    marker = tmp_path / "wh" / "reported"
    monkeypatch.setattr(daemon, "post_report", lambda *args: seen.append(marker.exists()) or post_report(*args))
    config = make_config(daemon, tmp_path, registration_url=server.url, update_dir=update_dir, start_id="start-1")
    stop, thread, result = run_in_thread(daemon, config)
    thread.join(timeout=30)
    stop.set()
    assert result["code"] == 0
    assert seen == [False, False, True] and marker.read_text() == "start-1\n"
    assert (tmp_path / "wh" / "update-requested").read_text() == f"{UPDATE_ID}\nforce\n"
    body = server.requests[0][2]
    assert body["update_supported"] is True and body["update_result"] is None
    assert set(body["activity"]) == {"jobs", "sessions"}
