"""Sandbox (bwrap) and OOM detection tests for wh_runner.py."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

RUNNER = Path(__file__).resolve().parent.parent / "wh_runner.py"


def run(*args: str, timeout: float = 60) -> tuple[dict, int]:
    completed = subprocess.run(
        [sys.executable, str(RUNNER), *args],
        capture_output=True, text=True, timeout=timeout,
    )
    lines = completed.stdout.splitlines()
    assert len(lines) == 1, completed.stdout + completed.stderr
    return json.loads(lines[0]), completed.returncode


def wait_finished(jobdir: Path, timeout: float = 20.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        view, _ = run("probe", str(jobdir))
        if view["state"] == "finished":
            return view
        time.sleep(0.05)
    raise AssertionError("job did not finish")


def bwrap_usable() -> bool:
    if not shutil.which("bwrap"):
        return False
    res = subprocess.run(
        ["bwrap", "--unshare-net", "--unshare-pid", "--ro-bind", "/", "/", "--proc", "/proc", "--", "/bin/true"],
        capture_output=True,
    )
    return res.returncode == 0


pytestmark = pytest.mark.skipif(not bwrap_usable(), reason="bwrap with user namespaces not available")


def test_bwrap_sandbox_blocks_network_hides_home_and_undeclared_storages(tmp_path: Path) -> None:
    fake_data = tmp_path / "data"
    allowed = fake_data / "allowed"
    undeclared = fake_data / "secret_share"
    secret_home = tmp_path / "fake_home"
    allowed.mkdir(parents=True)
    undeclared.mkdir(parents=True)
    (undeclared / "private.txt").write_text("should-not-be-readable")
    secret_home.mkdir()
    (secret_home / "secret.txt").write_text("top-secret")

    jobdir = tmp_path / "jobs" / "job-sbx"
    jobdir.mkdir(parents=True)
    body = f"""
set -u
# Declared storage is writable
echo hello > {allowed}/out.txt
# Undeclared storage under masked data root is hidden
if [ -e "{undeclared}/private.txt" ]; then echo UNDECLARED_LEAKED; exit 9; fi
# $HOME is tmpfs (does not contain secret.txt)
if [ -e "{secret_home}/secret.txt" ]; then echo HOME_LEAKED; exit 10; fi
# Rootfs is read-only
if touch /ro_probe 2>/dev/null; then echo ROOTFS_WRITABLE; exit 11; fi
# oom_score_adj was set to 1000
echo "OOM_ADJ=$(cat /proc/self/oom_score_adj)"
# Network namespace is unshared (cannot reach external)
python3 -c '
import socket
s = socket.socket()
try:
    s.connect(("1.1.1.1", 80))
    raise SystemExit(12)
except OSError:
    print("NET_BLOCKED")
'
"""
    (jobdir / "script.sh").write_text("#!/bin/bash\n" + body)
    (jobdir / "env.json").write_text(json.dumps({"HOME": str(secret_home), "WH_JOB_ID": "job-sbx"}))
    (jobdir / "sandbox.json").write_text(json.dumps({
        "network": False,
        "storages": [str(allowed)],
        "mask_dirs": [str(fake_data)],
        "oom_score_adj": 1000,
    }))

    view, code = run("launch", str(jobdir))
    assert code == 0
    finished = wait_finished(jobdir)
    out = (jobdir / "output.log").read_text()
    assert finished["result"]["exit_code"] == 0, out
    assert "NET_BLOCKED" in out
    assert "OOM_ADJ=1000" in out
    assert (allowed / "out.txt").read_text().strip() == "hello"


def test_bwrap_sandbox_sigterm_gives_checkpoint_grace_before_exit(tmp_path: Path) -> None:
    jobdir = tmp_path / "jobs" / "job-term"
    jobdir.mkdir(parents=True)
    marker = jobdir / "checkpoint_done"
    body = f"""
trap 'sleep 2; echo CHECKPOINTED > {marker}; exit 0' TERM
echo READY
sleep 30 &
wait $!
"""
    (jobdir / "script.sh").write_text("#!/bin/bash\n" + body)
    (jobdir / "env.json").write_text(json.dumps({"WH_JOB_ID": "job-term"}))
    (jobdir / "sandbox.json").write_text(json.dumps({"network": False, "storages": [], "oom_score_adj": 1000}))

    run("launch", str(jobdir))
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if (jobdir / "output.log").exists() and "READY" in (jobdir / "output.log").read_text():
            break
        time.sleep(0.05)

    view, code = run("stop", str(jobdir), "--reason", "preempted", "--grace", "10")
    assert code == 0
    finished = wait_finished(jobdir)
    assert finished["result"]["stop_reason"] == "preempted"
    assert finished["result"]["descendants_exited"] is True
    assert marker.exists() and marker.read_text().strip() == "CHECKPOINTED"


def test_oom_detection_waits_for_delayed_pool_host_update(tmp_path: Path) -> None:
    import threading

    pool_host = tmp_path / "pool-host.json"
    pool_host.write_text(json.dumps({"updated_at": time.time() - 3.0, "oom_kill_count": 2, "memory_limit_mb": 1024}))

    jobdir = tmp_path / "jobs" / "job-oom"
    jobdir.mkdir(parents=True)
    (jobdir / "script.sh").write_text("#!/bin/bash\nexit 137\n")
    (jobdir / "env.json").write_text(json.dumps({"WH_JOB_ID": "job-oom"}))
    (jobdir / "sandbox.json").write_text(json.dumps({
        "network": False,
        "storages": [],
        "oom_score_adj": 1000,
        "pool_host_file": str(pool_host),
    }))

    # Simulate watcher writing the incremented oom_kill_count 1.2 s after job exits.
    def delayed_watch() -> None:
        time.sleep(1.2)
        pool_host.write_text(json.dumps({"updated_at": time.time(), "oom_kill_count": 3, "memory_limit_mb": 1024}))

    t = threading.Thread(target=delayed_watch, daemon=True)
    t.start()
    run("launch", str(jobdir))
    finished = wait_finished(jobdir)
    t.join(timeout=5)
    assert finished["result"]["oom"] is True
    assert finished["result"]["stop_reason"] is None

