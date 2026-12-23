from __future__ import annotations

import json
import os
import signal
import subprocess
from pathlib import Path

import pytest

from wh_test_helpers import RECORD_ARGV, WORKER_DIR, hermetic_env, read_calls, write_executable

ENTRYPOINT = WORKER_DIR / "entrypoint.sh"


@pytest.fixture
def container(tmp_path, fake_bin):
    """Fake tailscaled/tailscale/daemon; FAKE_BACKEND_STATE is what `status --json` reports."""
    write_executable(fake_bin / "tailscaled", "#!/bin/bash\n" + RECORD_ARGV + "exec sleep 30\n")
    write_executable(
        fake_bin / "tailscale",
        "#!/bin/bash\n" + RECORD_ARGV
        + 'for a in "$@"; do [ "$a" = status ] && printf \'{"BackendState": "%s"}\\n\' "$FAKE_BACKEND_STATE"; done\n'
        + "exit 0\n",
    )
    daemon = tmp_path / "daemon.py"
    daemon.write_text(
        "import json, os, sys\n"
        "keys = ['WH_PROXY', 'WH_DIR', 'TS_AUTHKEY', 'WH_REGISTRATION_URL']\n"
        "json.dump({k: os.environ.get(k) for k in keys}, open(os.environ['DAEMON_OUT'], 'w'))\n"
        "sys.exit(int(os.environ.get('DAEMON_EXIT', '0')))\n"
    )
    env = hermetic_env(
        tmp_path, fake_bin,
        WH_DIR=str(tmp_path / "wh"),
        WH_WORKER_NAME="box-1",
        WH_LOGIN_SERVER="https://hs.example",
        WH_REGISTRATION_URL="http://100.64.0.1:12888",
        WH_DAEMON=str(daemon),
        WH_TS_WAIT_SECONDS="3",
        WH_POLL_SECONDS="0.1",
        WH_LOCAL_DIR=str(tmp_path / "local"),
        DAEMON_OUT=str(tmp_path / "daemon.json"),
    )
    return {"tmp": tmp_path, "env": env}


def run_entrypoint(container, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(ENTRYPOINT)], env={**container["env"], **env},
        capture_output=True, text=True, timeout=60,
    )


def up_args(container) -> list[str]:
    (call,) = [c for c in read_calls(container["tmp"] / "calls.jsonl") if c[0] == "tailscale" and "up" in c]
    return call[call.index("up") + 1:]


def test_running_identity_is_reused_without_authkey(container):
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running", TS_AUTHKEY="tskey-secret")
    assert result.returncode == 0, result.stderr
    args = up_args(container)
    assert not any(arg.startswith("--authkey") for arg in args)
    assert "--ssh" in args
    assert "--hostname=box-1" in args
    # Headscale >= 0.28 rejects advertised tags on pre-auth-key registrations.
    assert not any(arg.startswith("--advertise-tags") for arg in args)
    assert "--login-server=https://hs.example" in args
    assert "tskey-secret" not in result.stderr


def test_needs_login_passes_authkey(container):
    result = run_entrypoint(container, FAKE_BACKEND_STATE="NeedsLogin", TS_AUTHKEY="tskey-secret")
    assert result.returncode == 0, result.stderr
    args = up_args(container)
    assert "--authkey=tskey-secret" in args
    assert not any(arg.startswith("--advertise-tags") for arg in args)

def test_worker_env_carries_driver_library_path_for_jobs(container):
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running")
    assert result.returncode == 0, result.stderr
    worker_env = json.loads((Path(container["env"]["WH_DIR"]) / "harness" / "worker-env.json").read_text())
    assert worker_env["LD_LIBRARY_PATH"].split(":")[0] == "/.singularity.d/libs"
    assert worker_env["PATH"].split(":")[:2] == ["/usr/local/cuda/bin", "/usr/local/nvidia/bin"]


@pytest.mark.parametrize("devices", ["1,3", ""])
def test_lease_gpus_are_only_for_ssh_sessions(container, devices):
    harness = Path(container["env"]["WH_DIR"]) / "harness"
    lease = {"CUDA_VISIBLE_DEVICES": devices, "CUDA_DEVICE_ORDER": "PCI_BUS_ID"}
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running", **lease)
    assert result.returncode == 0, result.stderr
    sourced = subprocess.run(
        ["bash", "-c", 'source "$1" && printenv CUDA_VISIBLE_DEVICES CUDA_DEVICE_ORDER', "bash",
         str(harness / "session-env.sh")],
        env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, timeout=30, check=True,
    )
    assert sourced.stdout == f"{devices}\nPCI_BUS_ID\n"
    for name in ("worker-env.json", "worker-env.sh"):
        assert "CUDA" not in (harness / name).read_text()
    # A later start without a lease must not keep the old GPUs.
    assert run_entrypoint(container, FAKE_BACKEND_STATE="Running").returncode == 0
    assert (harness / "session-env.sh").read_text() == ""


def worker_env_uv_cache(container) -> Path:
    path = Path(container["env"]["WH_DIR"]) / "harness" / "worker-env.json"
    return Path(json.loads(path.read_text())["UV_CACHE_DIR"])


def test_uv_cache_prefers_first_writable_local_disk(container):
    local = container["tmp"] / "local"
    (local / "a-readonly").mkdir(parents=True)
    (local / "a-readonly").chmod(0o500)
    (local / "b-disk").mkdir()
    (local / "c-disk").mkdir()
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running")
    assert result.returncode == 0, result.stderr
    expected = local / "b-disk" / ".wh-uv-cache" / "box-1"
    assert worker_env_uv_cache(container) == expected
    assert expected.is_dir()


def test_uv_cache_falls_back_to_worker_dir(container):
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running")
    assert result.returncode == 0, result.stderr
    expected = Path(container["env"]["WH_DIR"]) / "cache" / "uv"
    assert worker_env_uv_cache(container) == expected
    assert expected.is_dir()


@pytest.mark.parametrize("next_disk", [True, False])
def test_uv_cache_skips_disk_with_unwritable_cache_dir(container, next_disk):
    local = container["tmp"] / "local"
    blocked = local / "a-shared" / ".wh-uv-cache"
    blocked.mkdir(parents=True)
    blocked.chmod(0o500)
    if next_disk:
        (local / "b-disk").mkdir()
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running")
    assert result.returncode == 0, result.stderr
    expected = (local / "b-disk" / ".wh-uv-cache" / "box-1" if next_disk
                else Path(container["env"]["WH_DIR"]) / "cache" / "uv")
    assert worker_env_uv_cache(container) == expected
    assert expected.is_dir()


def test_worker_env_sh_survives_sourcing_awkward_values(container):
    wh_dir = container["tmp"] / "it's a \"worker\"\n$(dir)"
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running", WH_DIR=str(wh_dir))
    assert result.returncode == 0, result.stderr
    sourced = subprocess.run(
        ["bash", "-c", 'source "$1" && printenv -0 UV_CACHE_DIR', "bash", str(wh_dir / "harness" / "worker-env.sh")],
        env={"PATH": "/usr/bin:/bin"}, capture_output=True, text=True, timeout=30, check=True,
    )
    assert sourced.stdout == f"{wh_dir}/cache/uv\0"



def test_authkey_file_is_read_when_login_needed(container):
    key = container["tmp"] / "authkey"
    key.write_text("tskey-from-file\n")
    result = run_entrypoint(container, FAKE_BACKEND_STATE="NeedsLogin", TS_AUTHKEY_FILE=str(key))
    assert result.returncode == 0, result.stderr
    assert "--authkey=tskey-from-file" in up_args(container)


def test_needs_login_without_key_fails_before_up(container):
    result = run_entrypoint(container, FAKE_BACKEND_STATE="NeedsLogin")
    assert result.returncode != 0
    assert not any(c[0] == "tailscale" and "up" in c for c in read_calls(container["tmp"] / "calls.jsonl"))


@pytest.mark.parametrize(("daemon_exit", "tailscaled", "code", "message"), [
    ("0", "exec sleep 30", 0, "worker daemon exited with status 0"),  # after stop-requested
    ("7", "exec sleep 30", 7, "worker daemon exited with status 7"),
    (None, "sleep 1; exit 0", 1, "tailscaled exited with status 0"),
    (None, "sleep 1; kill -9 $$", 137, "tailscaled exited with status 137"),
])
def test_end_of_daemon_or_tailscaled_ends_the_entrypoint_but_no_job(container, daemon_exit, tailscaled, code, message):
    """`None`: the daemon runs until the entrypoint ends it."""
    tmp = container["tmp"]
    fake_bin = Path(container["env"]["PATH"].split(":")[0])
    write_executable(fake_bin / "tailscaled", f"#!/bin/bash\necho $$ >{tmp}/tailscaled.pid\n{tailscaled}\n")
    write_executable(fake_bin / "uv", "#!/bin/bash\nexit 0\n")  # `uv cache prune` ends first
    # Jobs are detached as wh_runner.py does it.
    (tmp / "daemon.py").write_text(
        "import os, subprocess, sys, time\n"
        f"open('{tmp}/daemon.pid', 'w').write(str(os.getpid()))\n"
        "job = subprocess.Popen(['sleep', '60'], start_new_session=True,\n"
        "                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        f"open('{tmp}/job.pid', 'w').write(str(job.pid))\n"
        f"time.sleep(60) if {daemon_exit} is None else sys.exit({daemon_exit})\n"
    )
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running")
    assert result.returncode == code, result.stderr
    assert message in result.stderr
    job = int((tmp / "job.pid").read_text())
    try:
        os.kill(job, 0)
    finally:
        os.kill(job, signal.SIGKILL)
    for name in ("daemon", "tailscaled"):
        assert not Path("/proc", (tmp / f"{name}.pid").read_text().strip()).exists()

def test_tailscaled_that_ends_before_the_daemon_starts_is_noticed(container):
    fake_bin = Path(container["env"]["PATH"].split(":")[0])
    write_executable(fake_bin / "tailscaled", "#!/bin/bash\nsleep 0.3; exit 3\n")
    write_executable(fake_bin / "tailscale", "#!/bin/bash\ncase \"$*\" in *status*) echo '{\"BackendState\": \"Running\"}' ;; *) sleep 1 ;; esac\n")
    (container["tmp"] / "daemon.py").write_text("import time\ntime.sleep(60)\n")
    result = run_entrypoint(container)
    assert result.returncode == 3 and "tailscaled exited with status 3" in result.stderr

def test_tailscaled_is_userspace_with_state_under_wh_dir(container):
    run_entrypoint(container, FAKE_BACKEND_STATE="Running")
    (call,) = [c for c in read_calls(container["tmp"] / "calls.jsonl") if c[0] == "tailscaled"]
    wh_dir = Path(container["env"]["WH_DIR"])
    assert "--tun=userspace-networking" in call
    assert f"--state={wh_dir}/tailscale/state/tailscaled.state" in call


def test_daemon_gets_proxy_and_no_authkey_and_its_status_is_returned(container):
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running", TS_AUTHKEY="tskey-secret", DAEMON_EXIT="3")
    assert result.returncode == 3
    seen = json.loads((container["tmp"] / "daemon.json").read_text())
    assert seen["TS_AUTHKEY"] is None
    assert seen["WH_PROXY"].startswith("http://127.0.0.1:")
    assert seen["WH_REGISTRATION_URL"] == "http://100.64.0.1:12888"


def test_missing_required_configuration_fails(container):
    env = dict(container["env"])
    del env["WH_REGISTRATION_URL"]
    result = subprocess.run(["bash", str(ENTRYPOINT)], env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode != 0
    assert read_calls(container["tmp"] / "calls.jsonl") == []


def test_cache_target_becomes_home_cache_symlink(container):
    home = Path(container["env"]["HOME"])
    (home / ".cache" / "pip").mkdir(parents=True)
    target = container["tmp"] / "data" / "share" / ".wh-cache" / "box-1"
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running", WH_CACHE_TARGET=str(target))
    assert result.returncode == 0, result.stderr
    assert (home / ".cache").is_symlink() and os.readlink(home / ".cache") == str(target)
    assert target.is_dir()
    # A pre-existing real cache directory is kept aside, never deleted.
    assert (home / ".cache.old" / "pip").is_dir()
    # A restart with the same target keeps the link.
    assert run_entrypoint(container, FAKE_BACKEND_STATE="Running", WH_CACHE_TARGET=str(target)).returncode == 0
    assert os.readlink(home / ".cache") == str(target)


def test_removed_cache_target_drops_the_symlink_only(container):
    home = Path(container["env"]["HOME"])
    target = container["tmp"] / "share-cache"
    target.mkdir()
    (target / "keep").write_text("x")
    (home / ".cache").symlink_to(target)
    result = run_entrypoint(container, FAKE_BACKEND_STATE="Running", WH_CACHE_TARGET="")
    assert result.returncode == 0, result.stderr
    assert not (home / ".cache").is_symlink()
    assert (target / "keep").exists()
