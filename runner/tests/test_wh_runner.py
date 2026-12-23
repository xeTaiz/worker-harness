"""Behavior tests for wh_runner.py using real processes in temporary job dirs."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

RUNNER = Path(__file__).resolve().parent.parent / "wh_runner.py"


def run(*args: str, timeout: float = 60) -> "tuple[dict, int]":
    completed = subprocess.run(
        [sys.executable, str(RUNNER), *args],
        capture_output=True, text=True, timeout=timeout,
    )
    lines = completed.stdout.splitlines()
    assert len(lines) == 1, completed.stdout + completed.stderr
    return json.loads(lines[0]), completed.returncode


def make_job(tmp_path: Path, body: str, env: "dict | None" = None, script: bool = True) -> Path:
    jobdir = tmp_path / "jobs" / "job-1"
    jobdir.mkdir(parents=True)
    if script:
        (jobdir / "script.sh").write_text("#!/bin/bash\ncd {}\n{}\n".format(tmp_path, body))
    (jobdir / "env.json").write_text(json.dumps(env if env is not None else {"WH_JOB_ID": "job-1"}))
    return jobdir


def wait_for(predicate, timeout: float = 20.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.05)
    raise AssertionError("condition not met within {}s".format(timeout))


def wait_finished(jobdir: Path) -> "dict":
    return wait_for(lambda: (lambda view: view if view["state"] == "finished" else None)(
        run("probe", str(jobdir))[0]))


def pid_alive(pid: int) -> bool:
    try:
        stat = Path("/proc/{}/stat".format(pid)).read_text()
    except FileNotFoundError:
        return False
    return stat[stat.rfind(")") + 2] != "Z"


@pytest.fixture
def cleanup_groups():
    groups = []
    yield groups
    for pgid in groups:
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def test_probe_reports_absent_before_launch(tmp_path):
    assert run("probe", str(tmp_path / "missing"))[0] == {"state": "absent"}
    jobdir = make_job(tmp_path, "exit 0")
    assert run("probe", str(jobdir))[0] == {"state": "absent"}


def test_launch_returns_and_result_records_exit_code(tmp_path):
    jobdir = make_job(tmp_path, "echo out; echo err >&2; exit 0")
    view, code = run("launch", str(jobdir))
    assert code == 0
    assert view["state"] in ("running", "finished")
    runtime = json.loads((jobdir / "runtime.json").read_text())
    assert runtime["job_id"] == "job-1"
    assert runtime["boot_id"] == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    assert runtime["pgid"] != runtime["pid"]
    assert "requested_at" in json.loads((jobdir / "launch.json").read_text())

    result = wait_finished(jobdir)["result"]
    assert result["exit_code"] == 0
    assert result["signal"] is None
    assert result["descendants_exited"] is True
    assert result["stop_reason"] is None
    assert result["boot_id"] == runtime["boot_id"]
    assert result["finished_at"] >= runtime["started_at"]
    assert (jobdir / "output.log").read_text().split() == ["out", "err"]


def test_nonzero_exit_code_is_recorded(tmp_path):
    jobdir = make_job(tmp_path, "exit 3")
    run("launch", str(jobdir))
    assert wait_finished(jobdir)["result"]["exit_code"] == 3


def test_env_json_is_applied(tmp_path):
    jobdir = make_job(tmp_path, 'echo "[$CUDA_VISIBLE_DEVICES][$WH_JOB_ID][${HOME:+home}]"',
                      env={"CUDA_VISIBLE_DEVICES": "0,1", "WH_JOB_ID": "job-1"})
    run("launch", str(jobdir))
    wait_finished(jobdir)
    assert (jobdir / "output.log").read_text().strip() == "[0,1][job-1][home]"


def test_worker_env_is_merged_under_job_env(tmp_path):
    # Tailscale SSH sessions lack the driver library path; the worker supplies it.
    (tmp_path / "worker-env.json").write_text(json.dumps(
        {"LD_LIBRARY_PATH": "/.singularity.d/libs", "CUDA_VISIBLE_DEVICES": "worker-default"}))
    jobdir = make_job(tmp_path, 'echo "[$LD_LIBRARY_PATH][$CUDA_VISIBLE_DEVICES]"',
                      env={"CUDA_VISIBLE_DEVICES": "GPU-abc", "WH_JOB_ID": "job-1"})
    run("launch", str(jobdir))
    wait_finished(jobdir)
    assert (jobdir / "output.log").read_text().strip() == "[/.singularity.d/libs][GPU-abc]"


def test_second_launch_does_not_start_again(tmp_path):
    jobdir = make_job(tmp_path, "echo once")
    run("launch", str(jobdir))
    wait_finished(jobdir)
    view, code = run("launch", str(jobdir))
    assert code == 0
    assert view["state"] == "finished"
    assert view["already_launched"] is True
    assert (jobdir / "output.log").read_text() == "once\n"


def test_result_waits_for_detached_grandchild(tmp_path):
    jobdir = make_job(tmp_path, "setsid bash -c 'sleep 1.5; touch late' &\nexit 0")
    run("launch", str(jobdir))
    time.sleep(0.7)
    assert run("probe", str(jobdir))[0]["state"] == "running"
    assert not (jobdir / "result.json").exists()
    result = wait_finished(jobdir)["result"]
    assert (tmp_path / "late").exists()
    assert result["exit_code"] == 0
    assert result["finished_at"] >= os.stat(tmp_path / "late").st_mtime


def test_stop_kills_detached_grandchild_and_records_reason(tmp_path):
    jobdir = make_job(tmp_path, "setsid sleep 300 &\necho $! > grandchild\nsleep 300")
    run("launch", str(jobdir))
    grandchild = int(wait_for(lambda: (tmp_path / "grandchild").exists()
                              and (tmp_path / "grandchild").read_text().strip()))
    assert pid_alive(grandchild)

    view, code = run("stop", str(jobdir), "--reason", "user_cancelled", "--grace", "5")
    assert code == 0
    assert view["state"] == "finished"
    assert view["stop_reason"] == "user_cancelled"
    assert view["stop_already_requested"] is False
    assert view["result"]["stop_reason"] == "user_cancelled"
    assert view["result"]["signal"] == "SIGTERM"
    assert view["result"]["descendants_exited"] is True
    assert not pid_alive(grandchild)


def test_stop_escalates_to_kill_after_grace(tmp_path):
    jobdir = make_job(tmp_path, "trap '' TERM\nsleep 300 &\nwait")
    run("launch", str(jobdir))
    started = time.monotonic()
    view, _ = run("stop", str(jobdir), "--reason", "timeout", "--grace", "1")
    elapsed = time.monotonic() - started
    assert view["state"] == "finished"
    assert view["result"]["signal"] == "SIGKILL"
    assert view["result"]["exit_code"] is None
    assert view["result"]["stop_reason"] == "timeout"
    assert elapsed >= 1.0


def test_stop_is_sticky(tmp_path):
    jobdir = make_job(tmp_path, "sleep 300")
    run("launch", str(jobdir))
    first, _ = run("stop", str(jobdir), "--reason", "user_cancelled", "--grace", "5")
    second, code = run("stop", str(jobdir), "--reason", "other", "--grace", "0")
    assert code == 0
    assert second["state"] == "finished"
    assert second["stop_reason"] == "user_cancelled"
    assert second["stop_already_requested"] is True
    assert second["result"] == first["result"]


def test_stop_before_launch_prevents_start(tmp_path):
    jobdir = make_job(tmp_path, "touch started")
    view, _ = run("stop", str(jobdir), "--reason", "user_cancelled", "--grace", "5")
    assert view["stop_reason"] == "user_cancelled"
    run("launch", str(jobdir))
    result = wait_finished(jobdir)["result"]
    assert result["stop_reason"] == "user_cancelled"
    assert result["exit_code"] is None
    assert not (tmp_path / "started").exists()


def test_checkpoint_delivers_usr1_to_job(tmp_path):
    jobdir = make_job(tmp_path, "trap 'echo hit > checkpointed' USR1\ntouch ready\n"
                                "while [ ! -e checkpointed ]; do sleep 0.1; done\nexit 7")
    run("launch", str(jobdir))
    wait_for(lambda: (tmp_path / "ready").exists())
    view, code = run("signal", str(jobdir), "--name", "checkpoint")
    assert code == 0
    assert view["delivered"] is True
    assert wait_finished(jobdir)["result"]["exit_code"] == 7
    assert (tmp_path / "checkpointed").read_text() == "hit\n"


def test_checkpoint_on_finished_job_is_not_delivered(tmp_path):
    jobdir = make_job(tmp_path, "exit 0")
    run("launch", str(jobdir))
    wait_finished(jobdir)
    view, code = run("signal", str(jobdir), "--name", "checkpoint")
    assert code == 0
    assert view == {"state": "finished", "signal": "checkpoint", "delivered": False}


def test_killed_supervisor_is_reported_lost(tmp_path, cleanup_groups):
    jobdir = make_job(tmp_path, "sleep 300")
    view, _ = run("launch", str(jobdir))
    runtime = view["runtime"]
    cleanup_groups.append(runtime["pgid"])
    os.kill(runtime["pid"], signal.SIGKILL)
    wait_for(lambda: not pid_alive(runtime["pid"]))
    lost = run("probe", str(jobdir))[0]
    assert lost["state"] == "lost"
    assert lost["runtime"] == runtime
    assert "result" not in lost


def test_changed_boot_id_is_reported_lost(tmp_path):
    jobdir = make_job(tmp_path, "sleep 300")
    view, _ = run("launch", str(jobdir))
    forged = dict(view["runtime"], boot_id="previous-boot")
    (jobdir / "runtime.json").write_text(json.dumps(forged))
    assert run("probe", str(jobdir))[0]["state"] == "lost"
    (jobdir / "runtime.json").write_text(json.dumps(view["runtime"]))
    run("stop", str(jobdir), "--reason", "cleanup", "--grace", "1")


def launch_pids(jobdir: Path) -> "list[int]":
    """Live processes whose command line is ``... launch <jobdir>``."""
    pids = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            try:
                argv = (entry / "cmdline").read_bytes().split(b"\0")
            except OSError:
                continue
            if b"launch" in argv and str(jobdir).encode() in argv:
                pids.append(int(entry.name))
    return pids

def test_launch_that_died_before_runtime_is_lost(tmp_path):
    """A launch.json of any runner version without a live launch process never starts."""
    jobdir = make_job(tmp_path, "touch started")
    (jobdir / "launch.json").write_text(json.dumps({"requested_at": 1.0}))
    assert run("probe", str(jobdir))[0] == {"state": "lost"}
    view, _ = run("launch", str(jobdir))  # launch.json stays exclusive
    assert view["already_launched"] is True
    assert run("probe", str(jobdir))[0] == {"state": "lost"}
    assert not (tmp_path / "started").exists()

@pytest.mark.parametrize("supervisor_dies", [False, True])
def test_supervisor_without_runtime_is_starting_while_it_lives(tmp_path, supervisor_dies):
    jobdir = make_job(tmp_path, "exit 0")
    (jobdir / "env.json").unlink()
    os.mkfifo(str(jobdir / "env.json"))  # the supervisor blocks here, before runtime.json
    launcher = subprocess.Popen(
        [sys.executable, str(RUNNER), "launch", str(jobdir)], stdout=subprocess.DEVNULL)
    try:
        wait_for(lambda: [pid for pid in launch_pids(jobdir) if pid != launcher.pid])
        launcher.kill()  # e.g. the SSH session ended
        launcher.wait()
        assert run("probe", str(jobdir))[0] == {"state": "starting"}
        if not supervisor_dies:
            (jobdir / "env.json").write_text("{}")
            assert wait_finished(jobdir)["result"]["exit_code"] == 0
    finally:
        while launch_pids(jobdir):
            for pid in launch_pids(jobdir):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            time.sleep(0.05)
    assert run("probe", str(jobdir))[0]["state"] == ("lost" if supervisor_dies else "finished")

def test_missing_script_is_launch_failed(tmp_path):
    jobdir = make_job(tmp_path, "", script=False)
    view, code = run("launch", str(jobdir))
    assert code == 1
    assert view["state"] == "launch_failed"
    assert "script.sh" in view["launch_error"]["error"]
    assert not (jobdir / "runtime.json").exists()
    assert run("probe", str(jobdir))[0]["state"] == "launch_failed"


def test_usage_errors_print_one_json_object(tmp_path):
    view, code = run("stop", str(tmp_path), "--reason", "x")
    assert code == 1
    assert "grace" in view["error"]
    view, code = run("signal", str(tmp_path), "--name", "reboot")
    assert code == 1
    assert "error" in view
