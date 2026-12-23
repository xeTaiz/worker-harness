from __future__ import annotations

import json
import os
import signal
import subprocess
import time
from pathlib import Path

import pytest

from wh_test_helpers import RECORD_ARGV, WORKER_DIR, hermetic_env, read_calls, write_executable

ALLOCATION = WORKER_DIR / "slurm" / "wh-allocation.sh"


@pytest.fixture
def allocation(tmp_path, fake_bin):
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    (run_dir / "authkey").write_text("tskey\n")
    (run_dir / "lease.token").write_text("whl\n")
    settings = {
        "lease_id": "L1", "worker_name": "wh-ephemeral-0a1b2c3d", "walltime_seconds": 600, "termination_grace_seconds": 2,
        "runtime": "apptainer", "authkey_file": str(run_dir / "authkey"),
        "lease_token_file": str(run_dir / "lease.token"),
    }
    (run_dir / "settings.json").write_text(json.dumps(settings))
    # Fake start-wh.sh: records argv and runs until TERM (or exits with $FAKE_EXIT).
    start = write_executable(
        tmp_path / "start-wh.sh",
        # The trap comes first: the tests send TERM as soon as the call is recorded.
        "#!/bin/bash\n"
        + 'trap \'echo "$WH_STOP_TIMEOUT" >"$FAKE_STOPPED"; exit 143\' TERM\n'
        + RECORD_ARGV
        + '[ -n "${FAKE_EXIT:-}" ] && exit "$FAKE_EXIT"\n'
        + "while :; do sleep 0.1; done\n",
    )
    write_executable(fake_bin / "apptainer", "#!/bin/bash\n" + RECORD_ARGV)
    harness = run_dir / "runtime" / "harness"
    (harness / "bin").mkdir(parents=True)
    (harness / "bin" / "wh_runner-abc.py").write_text("")
    for job, finished in (("running-job", False), ("done-job", True), ("queued-job", None)):
        (harness / "jobs" / job).mkdir(parents=True)
        if finished is not None:
            (harness / "jobs" / job / "runtime.json").write_text("{}")
        if finished:
            (harness / "jobs" / job / "result.json").write_text("{}")
    env = hermetic_env(tmp_path, fake_bin, FAKE_STOPPED=str(tmp_path / "stopped"))
    return {"tmp": tmp_path, "run": run_dir, "start": start, "env": env, "settings": run_dir / "settings.json"}


def launch(allocation, settings: Path | None = None, **env: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        ["bash", str(ALLOCATION), str(allocation["start"]), "/images/w.sif", str(settings or allocation["settings"])],
        env={**allocation["env"], **env}, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )


def wait_for(predicate, timeout: float = 20) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError("condition not reached")


def calls(allocation, name):
    return [call[1:] for call in read_calls(allocation["tmp"] / "calls.jsonl") if call[0] == name]


def test_runs_start_wh_in_lease_mode_and_removes_credentials(allocation):
    process = launch(allocation, FAKE_EXIT="0")
    assert process.wait(timeout=30) == 0
    assert calls(allocation, "start-wh.sh") == [["/images/w.sif", "--lease", str(allocation["settings"])]]
    assert not (allocation["run"] / "authkey").exists()
    assert not (allocation["run"] / "lease.token").exists()


def test_worker_failure_propagates(allocation):
    process = launch(allocation, FAKE_EXIT="1")
    assert process.wait(timeout=30) == 1


def test_term_stops_worker_with_grace(allocation):
    process = launch(allocation)
    wait_for(lambda: calls(allocation, "start-wh.sh"))
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=30) == 143
    assert Path(allocation["env"]["FAKE_STOPPED"]).read_text().strip() == "2"


def test_walltime_ends_lease_normally(allocation):
    settings = json.loads(allocation["settings"].read_text())
    settings["walltime_seconds"] = 1
    allocation["settings"].write_text(json.dumps(settings))
    process = launch(allocation)
    assert process.wait(timeout=30) == 0
    assert Path(allocation["env"]["FAKE_STOPPED"]).exists()


def test_usr1_checkpoints_only_running_jobs(allocation):
    process = launch(allocation)
    wait_for(lambda: calls(allocation, "start-wh.sh"))
    process.send_signal(signal.SIGUSR1)
    wait_for(lambda: calls(allocation, "apptainer"))
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=30) == 143
    assert calls(allocation, "apptainer") == [[
        "exec", "instance://wh-ephemeral-0a1b2c3d", "python3", "/var/lib/wh/harness/bin/wh_runner-abc.py",
        "signal", "/var/lib/wh/harness/jobs/running-job", "--name", "checkpoint",
    ]]


def test_requeued_allocation_refuses(allocation):
    process = launch(allocation, SLURM_RESTART_COUNT="1")
    assert process.wait(timeout=30) == 1
    assert calls(allocation, "start-wh.sh") == []


@pytest.mark.parametrize("bad", [
    {"lease_id": "../x"},
    {"termination_grace_seconds": 0},
    {"termination_grace_seconds": -5},
    {"worker_name": "my lease"},
])
def test_invalid_settings_refuse(allocation, bad):
    settings = {**json.loads(allocation["settings"].read_text()), **bad}
    path = allocation["run"] / "bad.json"
    path.write_text(json.dumps(settings))
    process = launch(allocation, settings=path)
    assert process.wait(timeout=30) == 1
    assert calls(allocation, "start-wh.sh") == []


def test_one_second_grace_is_the_minimum_and_accepted(allocation):
    settings = json.loads(allocation["settings"].read_text())
    settings["termination_grace_seconds"] = 1
    allocation["settings"].write_text(json.dumps(settings))
    process = launch(allocation)
    wait_for(lambda: calls(allocation, "start-wh.sh"))
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=30) == 143
    assert Path(allocation["env"]["FAKE_STOPPED"]).read_text().strip() == "1"


def test_unresponsive_worker_is_killed_after_grace(allocation, tmp_path):
    write_executable(
        allocation["start"], "#!/bin/bash\ntrap '' TERM\n" + RECORD_ARGV + "while :; do sleep 0.1; done\n",
    )
    settings = json.loads(allocation["settings"].read_text())
    settings["termination_grace_seconds"] = 1
    allocation["settings"].write_text(json.dumps(settings))
    process = launch(allocation)
    wait_for(lambda: calls(allocation, "start-wh.sh"))
    started = time.monotonic()
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=60) == 143
    assert time.monotonic() - started < 40
    # The instance carries the Tailnet hostname, as start-wh.sh names it.
    assert ["instance", "stop", "--force", "wh-ephemeral-0a1b2c3d"] in calls(allocation, "apptainer")
    assert os.path.exists(allocation["run"] / "settings.json")
