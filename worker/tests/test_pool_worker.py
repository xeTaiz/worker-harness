"""Tests for wh-pool-watch.py, start-wh.sh --pool, daemon pool_host reporting, and pool installer."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

from wh_test_helpers import RECORD_ARGV, WORKER_DIR, hermetic_env, read_calls, read_env_file, write_executable


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


pool_watch = _load_module("wh_pool_watch", WORKER_DIR / "wh-pool-watch.py")
daemon = _load_module("wh_worker_daemon_pool_test", WORKER_DIR / "daemon" / "wh_worker_daemon.py")


# ── wh-pool-watch.py G1-G6 & hysteresis ───────────────────────────────


def test_watcher_g1_ignores_baseline_small_and_g2_triggers_on_new_compute():
    tracker = pool_watch.ActivityTracker(
        cgroup_rel="/user.slice/wh-worker-pool.service",
        resume_idle_seconds=900,
        is_pool_pid=lambda pid, rel: pid == 999,
    )
    baseline_gpus = [{
        "index": 0, "uuid": "GPU-1", "free_mb": 20000, "total_mb": 24000,
        "processes": [{"pid": 100, "type": "G", "used_mb": 300}],
    }]
    tracker.record_baseline(baseline_gpus)
    assert 100 in tracker.baseline_pids

    # Baseline < 1 GiB + pool job filling VRAM (< 1 GiB free) does NOT self-preempt (G5).
    gpus = [{
        "index": 0, "uuid": "GPU-1", "free_mb": 500, "total_mb": 24000,
        "processes": [
            {"pid": 100, "type": "G", "used_mb": 300},
            {"pid": 999, "type": "C", "used_mb": 23000},
        ],
    }]
    trig, reason, pool_uuids = tracker.evaluate_gpu(100.0, gpus, {})
    assert not trig and reason is None and pool_uuids == ["GPU-1"]


    # G2: new owner compute process >= 256 MiB triggers.
    gpus[0]["processes"].append({"pid": 200, "type": "C", "used_mb": 300})
    trig, reason, _ = tracker.evaluate_gpu(105.0, gpus, {})
    assert trig and "compute" in (reason or "")


def test_watcher_g3_g4_g5_g6_and_15m_hysteresis():
    tracker = pool_watch.ActivityTracker(
        cgroup_rel="/user.slice/wh-worker-pool.service",
        resume_idle_seconds=900,
        is_pool_pid=lambda pid, rel: False,
    )
    # G3: owner process >= 2 GiB triggers immediately.
    gpus = [{"index": 0, "uuid": "GPU-1", "free_mb": 18000, "total_mb": 24000,
             "processes": [{"pid": 10, "type": "G", "used_mb": 2048}]}]
    trig, reason, _ = tracker.evaluate_gpu(10.0, gpus, {})
    assert trig and "vram" in (reason or "")

    # G4: owner SM >= 30% sustained for 30s.
    gpus_sm = [{"index": 0, "uuid": "GPU-1", "free_mb": 20000, "total_mb": 24000,
                "processes": [{"pid": 11, "type": "G", "used_mb": 100}]}]
    assert not tracker.evaluate_gpu(100.0, gpus_sm, {11: 45.0})[0]
    assert tracker.evaluate_gpu(131.0, gpus_sm, {11: 45.0})[0]

    # G5: free VRAM < 1 GiB triggers.
    gpus_low = [{"index": 0, "uuid": "GPU-1", "free_mb": 512, "total_mb": 24000, "processes": []}]
    assert tracker.evaluate_gpu(200.0, gpus_low, {})[0]

    # G6: owner CPU > 25% for 60s and RAM < 15%.
    assert not tracker.evaluate_cpu_ram(
        300.0, host_busy_delta=50, host_total_delta=100, cgroup_cpu_usec_delta=0,
        elapsed_seconds=5.0, cpu_count=4, mem_avail_fraction=0.5,
    )[0]
    assert tracker.evaluate_cpu_ram(
        365.0, host_busy_delta=50, host_total_delta=100, cgroup_cpu_usec_delta=0,
        elapsed_seconds=5.0, cpu_count=4, mem_avail_fraction=0.5,
    )[0]
    assert tracker.evaluate_cpu_ram(
        400.0, host_busy_delta=0, host_total_delta=100, cgroup_cpu_usec_delta=0,
        elapsed_seconds=5.0, cpu_count=4, mem_avail_fraction=0.10,
    )[0]

    # Hysteresis: stays active until 900s after last trigger.
    p1 = tracker.step(1000.0, triggered=True, reason="owner_gpu_compute", memory_limit_mb=32768, oom_kill_count=1, pool_gpu_uuids=[])
    assert p1["owner_active"] is True
    p2 = tracker.step(1500.0, triggered=False, reason=None, memory_limit_mb=32768, oom_kill_count=1, pool_gpu_uuids=[])
    assert p2["owner_active"] is True
    p3 = tracker.step(1901.0, triggered=False, reason=None, memory_limit_mb=32768, oom_kill_count=1, pool_gpu_uuids=[])
    assert p3["owner_active"] is False and p3["owner_active_reason"] is None


def test_watcher_never_writes_through_what_a_job_left_in_wh_dir(tmp_path: Path):
    wh_dir = tmp_path / "state" / "wh-pool-1"
    wh_dir.mkdir(parents=True)
    target = tmp_path / "target"
    target.write_text("untouched")
    path = wh_dir / "pool-host.json"
    for name in ("pool-host.json", ".pool-host.json.tmp"):
        (wh_dir / name).symlink_to(target)
    pool_watch.write_atomic_json(path, {"a": 1})
    assert target.read_text() == "untouched" and json.loads(path.read_text()) == {"a": 1}
    path.unlink()
    (path / "full").mkdir(parents=True)
    pool_watch.write_atomic_json(path, {"a": 2})
    assert json.loads(path.read_text()) == {"a": 2}

def test_daemon_read_pool_host_fresh_and_stale(tmp_path: Path):
    p = tmp_path / "pool-host.json"
    # Missing file -> fail-safe owner_active=True
    missing = daemon.read_pool_host(p, now=1000.0)
    assert missing is not None and missing["owner_active"] is True and missing["owner_active_reason"] == "watcher_stale"

    # Fresh file
    p.write_text(json.dumps({"updated_at": 990.0, "owner_active": False, "memory_limit_mb": 16384, "oom_kill_count": 0, "pool_gpu_uuids": ["GPU-1"]}))
    fresh = daemon.read_pool_host(p, now=1000.0)
    assert fresh is not None and fresh["owner_active"] is False and fresh["memory_limit_mb"] == 16384

    # Stale > 60s -> fail-safe owner_active=True
    stale = daemon.read_pool_host(p, now=1100.0)
    assert stale is not None and stale["owner_active"] is True and stale["owner_active_reason"] == "watcher_stale"


def test_start_wh_pool_strips_home_mounts_and_local_disks(tmp_path: Path, fake_bin: Path):
    write_executable(
        fake_bin / "apptainer",
        "#!/bin/bash\n" + RECORD_ARGV
        + 'case "$1" in\n'
        + '  inspect) echo \'exec /usr/local/bin/wh-entrypoint "$@"\' ;;\n'
        + '  buildcfg) echo "PACKAGE_NAME=apptainer"; echo "APPTAINER_SUID_INSTALL=0" ;;\n'
        + '  instance)\n'
        + '    case "$2" in\n'
        + '      list) exit 0 ;;\n'
        + '      start) touch "$WH_STATE_DIR/wh-pool-12345678/stop-requested"; exit 0 ;;\n'
        + '    esac ;;\n'
        + 'esac\n',
    )
    env = hermetic_env(tmp_path, fake_bin)
    home = Path(env["HOME"])
    (home / "Work").mkdir()
    share = tmp_path / "share"
    local_disk = tmp_path / "nvme"
    share.mkdir()
    local_disk.mkdir()
    cfg = tmp_path / "pool-cfg"
    cfg.mkdir()
    (cfg / "authkey").write_text("tskey-pool\n")
    (cfg / "worker.json").write_text(json.dumps({
        "worker_id": "12345678-0000-4000-8000-000000000001",
        "worker_name": "wh-pool-12345678",
        "registration_url": "http://100.64.0.1:12888",
        "login_server": "https://hs.example",
        "authkey_file": str(cfg / "authkey"),
        "home_mounts": ["Work"],
        "pool": True,
    }))
    (cfg / "storages.json").write_text(json.dumps([
        {"name": "datasets", "host_path": str(share)},
        {"name": "scratch", "host_path": str(local_disk), "local": True},
        {"cache": "/data/datasets/.cache"},
    ]))
    sif = tmp_path / "wh-worker.sif"
    sif.write_text("sif")
    state = tmp_path / "state"
    env.update({
        "WH_CONFIG_DIR": str(cfg),
        "WH_STATE_DIR": str(state),
        "WH_POOL_WATCH_SCRIPT": str(tmp_path / "no-watch.py"),
    })
    res = subprocess.run(
        ["bash", str(WORKER_DIR / "start-wh.sh"), str(sif), "--pool"],
        env=env, capture_output=True, text=True, timeout=30,
    )
    assert res.returncode == 0, res.stderr
    calls = read_calls(tmp_path / "calls.jsonl")
    start_call = next(c for c in calls if c[:3] == ["apptainer", "instance", "start"])
    joined = " ".join(start_call)
    assert f"{share}:/data/datasets" in joined
    assert "/local/scratch" not in joined
    assert "/Work" not in joined
    # bubblewrap needs it for `--dev`, and `--contain` leaves it out.
    assert start_call[start_call.index("/dev/full") - 1] == "--bind"
    container_env = read_env_file(state / "wh-pool-12345678.env")
    assert container_env["WH_POOL_HOST_FILE"] == "/var/lib/wh/pool-host.json"
    assert container_env["WH_HOME_MOUNTS"] == container_env["WH_LOCAL_VOLUMES"] == ""
