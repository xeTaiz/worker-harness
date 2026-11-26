from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

from wh_test_helpers import WORKER_DIR, hermetic_env, read_calls, write_executable

START_WH = WORKER_DIR / "start-wh.sh"
FAKE_APPTAINER = Path(__file__).with_name("fake_apptainer.sh")
HOST = "wh-shared-0a1b2c3d"


@pytest.fixture
def world(tmp_path, fake_bin):
    shutil.copy(FAKE_APPTAINER, fake_bin / "apptainer")
    write_executable(fake_bin / "nvidia-smi", "#!/bin/sh\nexit 9\n")
    image = tmp_path / "wh-worker.sif"
    image.write_text("sif")
    env = hermetic_env(tmp_path, fake_bin, FAKE_STATE=str(tmp_path / "instances"), WH_SUPERVISE_INTERVAL="0")
    config = Path(env["HOME"]) / ".config" / "wh-worker"
    config.mkdir(parents=True)
    authkey = config / "authkey"
    authkey.write_text("tskey-auth\n")
    (config / "worker.json").write_text(json.dumps({
        "worker_id": "0a1b2c3d-0000-4000-8000-000000000001",
        "worker_name": HOST,
        "display_name": "box 1 (GPU lab)",
        "registration_url": "http://100.64.0.1:12888",
        "login_server": "https://hs.example",
        "tags": ["tag:wh-worker-shared"],
        "authkey_file": str(authkey),
    }))
    return {"tmp": tmp_path, "bin": fake_bin, "image": image, "env": env, "config": config}


def run_start(world, *args: str, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(START_WH), str(world["image"]), *args],
        env={**world["env"], **env}, capture_output=True, text=True, timeout=60,
    )


def runtime_calls(world, action: str) -> list[list[str]]:
    return [call[3:] for call in read_calls(world["tmp"] / "calls.jsonl")
            if call[0] == "apptainer" and call[1:3] == ["instance", action]]


def bind_args(argv: list[str]) -> list[str]:
    return [argv[i + 1] for i, arg in enumerate(argv) if arg == "--bind"]


def env_file(argv: list[str]) -> dict[str, str]:
    path = argv[argv.index("--env-file") + 1]
    script = f"set -a; . {path!s}; env -0"
    out = subprocess.run(["env", "-i", "bash", "-c", script], capture_output=True, text=True, check=True).stdout
    return dict(item.split("=", 1) for item in out.split("\0") if "=" in item)


def make_lease(world, lease_id="L42", **fields) -> Path:
    run_dir = world["tmp"] / "runs" / lease_id
    run_dir.mkdir(parents=True)
    (run_dir / "authkey").write_text("tskey-eph\n")
    (run_dir / "lease.token").write_text("whl_x\n")
    settings = {
        "lease_id": lease_id,
        "worker_id": "worker-uuid",
        "worker_name": f"wh-ephemeral-{lease_id.lower()}",
        "registration_url": "http://100.64.0.1:12888",
        "login_server": "https://hs.example",
        "ts_tags": ["tag:wh-ephemeral"],
        "authkey_file": str(run_dir / "authkey"),
        "lease_token_file": str(run_dir / "lease.token"),
        "gpu_count": 0,
        "walltime_seconds": 3600,
    }
    settings.update(fields)
    path = run_dir / "settings.json"
    path.write_text(json.dumps(settings))
    return path


def test_persistent_instance_uses_pid_namespace_and_core_binds(world):
    result = run_start(world)
    assert result.returncode == 1, result.stderr
    assert f"instance {HOST} exited" in result.stderr
    (argv,) = runtime_calls(world, "start")
    # The server-generated hostname names the instance, never the display name.
    assert argv[-2:] == [str(world["image"]), HOST]
    # `instance start` implies a PID namespace; --no-init would disable it.
    assert "--no-init" not in argv
    assert "--nv" not in argv
    wh_dir = Path(world["env"]["HOME"]) / f".local/share/wh-worker/state/{HOST}"
    assert bind_args(argv) == [
        f"{wh_dir}:/var/lib/wh",
        f"{world['config'] / 'authkey'}:/etc/wh/authkey:ro",
        "/etc/machine-id:/etc/wh-host-machine-id:ro",
    ]
    container_env = env_file(argv)
    assert container_env["WH_WORKER_NAME"] == HOST
    assert container_env["WH_DISPLAY_NAME"] == "box 1 (GPU lab)"
    assert container_env["WH_WORKER_ID"] == "0a1b2c3d-0000-4000-8000-000000000001"
    assert container_env["WH_TS_TAGS"] == "tag:wh-worker-shared"
    assert container_env["WH_LOGIN_SERVER"] == "https://hs.example"
    assert container_env["WH_REGISTRATION_URL"] == "http://100.64.0.1:12888"
    assert container_env["TS_AUTHKEY_FILE"] == "/etc/wh/authkey"
    assert "WH_LEASE_ID" not in container_env


def test_exit_zero_only_when_orchestrator_requested_stop(world):
    result = run_start(world, FAKE_STOP_REQUESTED="1")
    assert result.returncode == 0, result.stderr


def test_image_without_startscript_is_refused(world):
    # A SIF converted from the OCI image has only a runscript: `instance start`
    # would leave an idle instance that never registers.
    result = run_start(world, FAKE_NO_STARTSCRIPT="1")
    assert result.returncode == 1
    assert "no startscript" in result.stderr and "Singularity.def" in result.stderr
    assert runtime_calls(world, "start") == []
    inspect = [call for call in read_calls(world["tmp"] / "calls.jsonl") if call[1] == "inspect"]
    assert inspect == [["apptainer", "inspect", "--startscript", str(world["image"])]]


@pytest.mark.parametrize("field", ["worker_id", "worker_name"])
def test_persistent_config_requires_identity(world, field):
    path = world["config"] / "worker.json"
    data = json.loads(path.read_text())
    del data[field]
    path.write_text(json.dumps(data))
    result = run_start(world)
    assert result.returncode != 0
    assert field in result.stderr
    assert runtime_calls(world, "start") == []


def test_storages_json_binds_to_data(world):
    datasets = world["tmp"] / "shares" / "datasets"
    scratch = world["tmp"] / "shares" / "scratch-link"
    datasets.mkdir(parents=True)
    scratch.symlink_to(datasets)
    (world["config"] / "storages.json").write_text(json.dumps([
        {"name": "datasets", "host_path": str(datasets)},
        {"name": "scratch", "host_path": str(scratch)},
    ]))
    run_start(world)
    (argv,) = runtime_calls(world, "start")
    assert bind_args(argv)[-2:] == [f"{datasets}:/data/datasets", f"{datasets}:/data/scratch"]


@pytest.mark.parametrize(
    "storages",
    [
        [{"name": "missing", "host_path": "/nonexistent/wh-share"}],
        [{"name": "../escape", "host_path": "/tmp"}],
        [{"name": "a", "host_path": "relative/path"}],
        {"name": "a"},
    ],
)
def test_invalid_storages_refuse_to_start(world, storages):
    (world["config"] / "storages.json").write_text(json.dumps(storages))
    result = run_start(world)
    assert result.returncode != 0
    assert runtime_calls(world, "start") == []


def test_gpu_host_gets_nv(world):
    write_executable(world["bin"] / "nvidia-smi", "#!/bin/sh\necho 'GPU 0: Fake (UUID: GPU-1)'\n")
    run_start(world)
    (argv,) = runtime_calls(world, "start")
    assert "--nv" in argv


def test_leftover_instance_is_stopped_before_start(world):
    state = world["tmp"] / "instances"
    state.mkdir()
    (state / HOST).write_text("100\n\n")
    run_start(world)
    calls = [call[2] for call in read_calls(world["tmp"] / "calls.jsonl") if call[1] == "instance"]
    assert calls.index("stop") < calls.index("start")
    assert runtime_calls(world, "stop")[0][-1] == HOST


def test_named_instances_are_isolated(world):
    run_start(world, "--instance", "wh-extra")
    (argv,) = runtime_calls(world, "start")
    assert argv[-1] == "wh-extra"
    assert bind_args(argv)[0].endswith("/state/wh-extra:/var/lib/wh")
    assert runtime_calls(world, "stop") == []


def test_invalid_instance_name_is_rejected(world):
    result = run_start(world, "--instance", "bad name")
    assert result.returncode != 0
    assert runtime_calls(world, "start") == []


def test_lease_mode_isolates_state_and_passes_lease_identity(world):
    settings = make_lease(world)
    run_dir = settings.parent
    result = run_start(world, "--lease", str(settings))
    assert result.returncode == 1, result.stderr
    (argv,) = runtime_calls(world, "start")
    assert argv[-1] == "wh-ephemeral-l42"
    assert "--contain" in argv and "--nv" not in argv
    binds = bind_args(argv)
    assert binds[0] == f"{run_dir / 'runtime'}:/var/lib/wh"
    assert f"{run_dir / 'authkey'}:/etc/wh/authkey:ro" in binds
    assert f"{run_dir / 'lease.token'}:/etc/wh/lease.token:ro" in binds
    container_env = env_file(argv)
    assert container_env["WH_LEASE_ID"] == "L42"
    assert container_env["WH_WORKER_NAME"] == "wh-ephemeral-l42"
    assert container_env["WH_LEASE_GPU_COUNT"] == "0"
    assert container_env["WH_WORKER_ID"] == "worker-uuid"
    assert container_env["WH_LEASE_TOKEN_FILE"] == "/etc/wh/lease.token"
    assert container_env["WH_TS_TAGS"] == "tag:wh-ephemeral"
    assert container_env["WH_VISIBLE_GPUS"] == ""
    assert not (Path(world["env"]["HOME"]) / ".local/share/wh-worker/state").exists()


def test_two_leases_do_not_share_state(world):
    first = make_lease(world, "A1")
    second = make_lease(world, "B2")
    run_start(world, "--lease", str(first))
    run_start(world, "--lease", str(second))
    starts = runtime_calls(world, "start")
    assert [argv[-1] for argv in starts] == ["wh-ephemeral-a1", "wh-ephemeral-b2"]
    assert bind_args(starts[0])[0] != bind_args(starts[1])[0]


def test_gpu_lease_uses_allocation_devices(world):
    settings = make_lease(world, gpu_count=2)
    run_start(world, "--lease", str(settings), CUDA_VISIBLE_DEVICES="2,3")
    (argv,) = runtime_calls(world, "start")
    assert "--nv" in argv
    assert env_file(argv)["CUDA_VISIBLE_DEVICES"] == "2,3"
    assert env_file(argv)["WH_VISIBLE_GPUS"] == "2,3"
    assert env_file(argv)["WH_LEASE_GPU_COUNT"] == "2"
    assert env_file(argv)["CUDA_DEVICE_ORDER"] == "PCI_BUS_ID"


def test_gpu_lease_settings_override_environment(world):
    settings = make_lease(world, gpu_count=1, cuda_visible_devices="1")
    run_start(world, "--lease", str(settings), CUDA_VISIBLE_DEVICES="0")
    (argv,) = runtime_calls(world, "start")
    assert env_file(argv)["CUDA_VISIBLE_DEVICES"] == "1"


def test_gpu_lease_without_devices_fails(world):
    settings = make_lease(world, gpu_count=1)
    result = run_start(world, "--lease", str(settings))
    assert result.returncode != 0
    assert runtime_calls(world, "start") == []


def test_lease_storages_override_storages_json(world):
    share = world["tmp"] / "cluster-share"
    share.mkdir()
    (world["config"] / "storages.json").write_text(json.dumps([{"name": "home", "host_path": str(world["tmp"])}]))
    settings = make_lease(world, storages=[{"name": "project", "host_path": str(share)}])
    run_start(world, "--lease", str(settings))
    (argv,) = runtime_calls(world, "start")
    data_binds = [bind for bind in bind_args(argv) if ":/data/" in bind]
    assert data_binds == [f"{share}:/data/project"]


def test_lease_with_missing_credentials_is_rejected(world):
    settings = make_lease(world)
    (settings.parent / "lease.token").unlink()
    result = run_start(world, "--lease", str(settings))
    assert result.returncode != 0
    assert runtime_calls(world, "start") == []


def test_runtime_failure_propagates(world):
    result = run_start(world, FAKE_START_FAIL="1")
    assert result.returncode != 0
    assert runtime_calls(world, "list") == [[HOST]]


def test_signal_stops_instance(world):
    process = subprocess.Popen(
        ["bash", str(START_WH), str(world["image"])],
        env={**world["env"], "FAKE_LIST_BEFORE_EXIT": "100000", "WH_SUPERVISE_INTERVAL": "0.2"},
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        for _ in range(200):
            if runtime_calls(world, "start"):
                break
            subprocess.run(["sleep", "0.05"], check=True)
        process.terminate()
        assert process.wait(timeout=30) == 143
    finally:
        process.kill()
    assert runtime_calls(world, "stop")[-1][-1] == HOST
    assert not (world["tmp"] / "instances" / HOST).exists()
