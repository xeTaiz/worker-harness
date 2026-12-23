from __future__ import annotations

import json
import os
import pwd
import shutil
import subprocess
from pathlib import Path

import pytest

from wh_test_helpers import WORKER_DIR, hermetic_env, read_calls, read_env_file, write_executable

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
    return read_env_file(argv[argv.index("--env-file") + 1])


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
    assert container_env["WH_LOGIN_SERVER"] == "https://hs.example"
    assert container_env["WH_REGISTRATION_URL"] == "http://100.64.0.1:12888"
    # The Tailnet tag is bound to the pre-auth key (Headscale >= 0.28).
    assert not any("TAGS" in key for key in container_env)
    assert container_env["TS_AUTHKEY_FILE"] == "/etc/wh/authkey"
    assert "WH_LEASE_ID" not in container_env
    # Without fakeroot the SSH user is the invoking host user.
    user = pwd.getpwuid(os.getuid()).pw_name
    assert [container_env[key] for key in ("SSH_USER", "USER", "LOGNAME")] == [user] * 3


def test_persistent_worker_is_contained_in_its_own_home(world):
    run_start(world)
    (argv,) = runtime_calls(world, "start")
    wh_dir = Path(world["env"]["HOME"]) / f".local/share/wh-worker/state/{HOST}"
    user = pwd.getpwuid(os.getuid()).pw_name
    assert "--contain" in argv
    # With `bind-paths`, SingularityCE >= 4.4 leaves out /etc/resolv.conf: no name server.
    assert [arg for arg in argv if "no-mount" in arg] == ["--no-mount=cwd,hostfs"]
    assert argv[argv.index("--home") + 1] == f"{wh_dir / 'home'}:/home/{user}"
    assert argv[argv.index("--workdir") + 1] == str(wh_dir / "work")
    assert (wh_dir / "home").is_dir() and (wh_dir / "work").is_dir()
    host_home = world["env"]["HOME"]
    # Only the authkey file itself (read-only) comes from ~/.config/wh-worker.
    sources = [b.split(":")[0] for b in bind_args(argv) if not b.endswith(":/etc/wh/authkey:ro")]
    assert not any(s == host_home or s.startswith((f"{host_home}/.ssh", f"{host_home}/.config")) for s in sources)
    container_env = env_file(argv)
    assert (container_env["WH_LOCAL_VOLUMES"], container_env["WH_HOME_MOUNTS"], container_env["WH_CACHE_TARGET"]) \
        == ("", "", "")


def test_unsupported_host_falls_back_to_writable_tmpfs(world):
    # buildcfg fails: privilege unknown, no persistent overlay possible.
    result = run_start(world)
    (argv,) = runtime_calls(world, "start")
    assert "--writable-tmpfs" in argv and "--overlay" not in argv
    assert "overlay: tmpfs" in result.stderr and "lost on restart" in result.stderr
    assert env_file(argv)["WH_OVERLAY_KIND"] == "tmpfs"


def test_rootless_fakeroot_host_gets_overlay_directory(world):
    run_start(world, **fakeroot_host(world))
    (argv,) = runtime_calls(world, "start")
    wh_dir = Path(world["env"]["HOME"]) / f".local/share/wh-worker/state/{HOST}"
    assert "--fakeroot" in argv
    assert argv[argv.index("--overlay") + 1] == str(wh_dir / "overlay")
    assert (wh_dir / "overlay").is_dir()
    assert "--writable-tmpfs" not in argv
    assert argv[argv.index("--home") + 1] == f"{wh_dir / 'home'}:/root"
    assert env_file(argv)["WH_OVERLAY_KIND"] == "dir"


def test_rootless_singularity_cannot_use_overlay_directory(world):
    run_start(world, FAKE_PACKAGE="singularity-ce", **fakeroot_host(world))
    (argv,) = runtime_calls(world, "start")
    assert "--writable-tmpfs" in argv and "--overlay" not in argv


def test_suid_host_creates_overlay_image_once_and_reuses_it(world):
    host = fakeroot_host(world, suid="1", setuid_starter=True)
    data = json.loads((world["config"] / "worker.json").read_text())
    (world["config"] / "worker.json").write_text(json.dumps({**data, "overlay_size_mb": 128}))
    run_start(world, FAKE_NO_SPARSE="1", **host)
    run_start(world, FAKE_NO_SPARSE="1", **host)
    image = Path(world["env"]["HOME"]) / f".local/share/wh-worker/state/{HOST}/overlay.img"
    calls = read_calls(world["tmp"] / "calls.jsonl")
    creates = [c for c in calls if c[1:3] == ["overlay", "create"] and "--help" not in c]
    # Created beside the state directory, where no job can plant a link.
    assert creates == [["apptainer", "overlay", "create", "--size", "128", f"{image.parent}.overlay.tmp"]]
    assert image.stat().st_size == 128 * 1024 * 1024
    starts = runtime_calls(world, "start")
    assert len(starts) == 2
    for argv in starts:
        assert "--fakeroot" not in argv
        assert argv[argv.index("--overlay") + 1] == str(image)
        assert (env_file(argv)["WH_OVERLAY_KIND"], env_file(argv)["WH_OVERLAY_SIZE_MB"]) == ("image", "128")


def test_overlay_image_is_sparse_when_supported(world):
    run_start(world, **fakeroot_host(world, suid="1", setuid_starter=True))
    creates = [c for c in read_calls(world["tmp"] / "calls.jsonl")
               if c[1:3] == ["overlay", "create"] and "--help" not in c]
    assert creates[0][3:6] == ["--size", "20480", "--sparse"]


def test_worker_json_can_force_tmpfs_overlay(world):
    data = json.loads((world["config"] / "worker.json").read_text())
    (world["config"] / "worker.json").write_text(json.dumps({**data, "overlay": "tmpfs"}))
    run_start(world, **fakeroot_host(world, suid="1", setuid_starter=True))
    (argv,) = runtime_calls(world, "start")
    assert "--writable-tmpfs" in argv and "--overlay" not in argv


def test_lease_has_no_overlay(world):
    run_start(world, "--lease", str(make_lease(world)), **fakeroot_host(world))
    (argv,) = runtime_calls(world, "start")
    assert "--overlay" not in argv and "--writable-tmpfs" not in argv
    assert env_file(argv)["WH_OVERLAY_KIND"] == "none"


def test_local_disks_and_cache_target(world):
    share = world["tmp"] / "shares" / "datasets"
    scratch = world["tmp"] / "disks" / "nvme"
    share.mkdir(parents=True)
    scratch.mkdir(parents=True)
    (world["config"] / "storages.json").write_text(json.dumps([
        {"name": "datasets", "host_path": str(share)},
        {"name": "scratch", "host_path": str(scratch), "local": True},
        {"cache": "/data/datasets/.wh-cache/box"},
    ]))
    run_start(world)
    (argv,) = runtime_calls(world, "start")
    assert bind_args(argv)[-2:] == [f"{share}:/data/datasets", f"{scratch}:/local/scratch"]
    container_env = env_file(argv)
    assert container_env["WH_LOCAL_VOLUMES"] == "scratch"
    assert container_env["WH_CACHE_TARGET"] == "/data/datasets/.wh-cache/box"


@pytest.mark.parametrize("cache", ["/data/other/c", "/home/x/.cache", "/data/datasets/../x", "/data", "relative"])
def test_cache_outside_configured_mounts_is_rejected(world, cache):
    share = world["tmp"] / "shares" / "datasets"
    share.mkdir(parents=True)
    (world["config"] / "storages.json").write_text(json.dumps([
        {"name": "datasets", "host_path": str(share)}, {"cache": cache},
    ]))
    result = run_start(world)
    assert result.returncode != 0 and "cache" in result.stderr
    assert runtime_calls(world, "start") == []


def test_home_mounts_bind_chosen_folders_into_worker_home(world):
    home = Path(world["env"]["HOME"])
    (home / "Work").mkdir()
    (home / "Documents").mkdir()
    data = json.loads((world["config"] / "worker.json").read_text())
    (world["config"] / "worker.json").write_text(json.dumps({**data, "home_mounts": ["Work"]}))
    run_start(world)
    (argv,) = runtime_calls(world, "start")
    user = pwd.getpwuid(os.getuid()).pw_name
    assert bind_args(argv)[-1] == f"{home / 'Work'}:/home/{user}/Work"
    assert not any("Documents" in bind for bind in bind_args(argv))
    assert env_file(argv)["WH_HOME_MOUNTS"] == "Work"


@pytest.mark.parametrize("blocked_by", ["link", "file"])
def test_blocked_home_mount_is_skipped(world, blocked_by):
    home = Path(world["env"]["HOME"])
    worker_home = home / f".local/share/wh-worker/state/{HOST}/home"
    worker_home.mkdir(parents=True)
    for name in ("Data", "Work"):
        (home / name).mkdir()
    if blocked_by == "link":
        (worker_home / "Work").symlink_to("/nowhere")
    else:
        (worker_home / "Work").write_text("x")
    set_config(world, home_mounts=["Work", "Data"])
    result = run_start(world)
    (argv,) = runtime_calls(world, "start")
    assert "~/Work is not mounted" in result.stderr
    assert env_file(argv)["WH_HOME_MOUNTS"] == "Data"
    assert [bind.split(":")[0] for bind in bind_args(argv) if bind.startswith(f"{home}/") and "/." not in bind] == [f"{home}/Data"]

def state_dir(world) -> Path:
    return Path(world["env"]["HOME"]) / f".local/share/wh-worker/state/{HOST}"

@pytest.mark.parametrize("kind", ["link", "file"])
@pytest.mark.parametrize("name", ["work", "work/tmp", "work/var_tmp", "overlay", "overlay/upper", "overlay/work", "overlay.img"])
def test_what_a_job_put_in_place_of_a_mounted_name_is_moved_away(world, name, kind):
    if kind == "file" and name == "overlay.img":
        pytest.skip("a file is what belongs there")
    wh_dir = state_dir(world)
    planted = wh_dir / name
    planted.parent.mkdir(parents=True, exist_ok=True)
    outside = world["tmp"] / "outside"
    outside.mkdir()
    (outside / "secret").write_text("untouched")
    if kind == "link":
        planted.symlink_to(outside)
    else:
        planted.write_text("of a job")
    host = fakeroot_host(world, suid="1", setuid_starter=True) if name == "overlay.img" else fakeroot_host(world)
    result = run_start(world, **host)
    (argv,) = runtime_calls(world, "start")
    assert f"in the place of {planted}" in result.stderr
    (moved,) = wh_dir.parent.glob(f"{HOST}.replaced-*")
    assert moved.is_symlink() if kind == "link" else moved.read_text() == "of a job"
    assert not planted.is_symlink() and (planted.is_file() if name == "overlay.img" else not planted.is_file())
    assert [path.name for path in outside.iterdir()] == ["secret"] and (outside / "secret").read_text() == "untouched"
    overlay = argv[argv.index("--overlay") + 1]
    assert overlay == str(wh_dir / ("overlay.img" if name == "overlay.img" else "overlay"))

def test_directory_in_place_of_the_overlay_image_is_moved_away(world):
    (state_dir(world) / "overlay.img").mkdir(parents=True)
    run_start(world, **fakeroot_host(world, suid="1", setuid_starter=True))
    assert len(runtime_calls(world, "start")) == 1
    assert (state_dir(world) / "overlay.img").is_file()

def test_link_at_an_unused_overlay_name_does_not_matter(world):
    state_dir(world).mkdir(parents=True)
    link = state_dir(world) / "overlay.img"
    link.symlink_to("/nowhere")
    result = run_start(world, **fakeroot_host(world))
    assert len(runtime_calls(world, "start")) == 1
    assert link.is_symlink() and "in the place of" not in result.stderr

@pytest.mark.parametrize("name", [".ssh", ".config", "../etc", "missing", "secrets"])
def test_home_mounts_never_expose_ssh_or_config(world, name):
    home = Path(world["env"]["HOME"])
    (home / ".ssh").mkdir()
    (home / ".config" / "x").mkdir(parents=True, exist_ok=True)
    (home / "secrets").symlink_to(home / ".ssh")
    data = json.loads((world["config"] / "worker.json").read_text())
    (world["config"] / "worker.json").write_text(json.dumps({**data, "home_mounts": [name]}))
    result = run_start(world)
    assert result.returncode != 0 and "home_mounts" in result.stderr
    assert runtime_calls(world, "start") == []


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
    user = pwd.getpwuid(os.getuid()).pw_name
    assert argv[argv.index("--home") + 1] == f"{run_dir / 'runtime' / 'home'}:/home/{user}"
    assert env_file(argv)["SSH_USER"] == user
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
    assert not any("TAGS" in key for key in container_env)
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


def set_config(world, **fields) -> None:
    path = world["config"] / "worker.json"
    path.write_text(json.dumps({**json.loads(path.read_text()), **fields}))

def test_values_reach_the_container_unchanged(world):
    for name in ("nvme", "scratch"):
        (world["tmp"] / name).mkdir()
    (world["config"] / "storages.json").write_text(json.dumps(
        [{"name": name, "host_path": str(world["tmp"] / name), "local": True} for name in ("scratch", "nvme")]))
    display_name = r"""Büro "PC" 1 'x', 100% #5 ;&|*{a,b}~!"""
    (Path(world["env"]["HOME"]) / r"a\b").mkdir()
    set_config(world, display_name=display_name, home_mounts=[r"a\b"])
    run_start(world)
    (argv,) = runtime_calls(world, "start")
    container_env = env_file(argv)
    assert container_env["WH_DISPLAY_NAME"] == display_name
    assert container_env["WH_LOCAL_VOLUMES"] == "scratch,nvme"
    assert container_env["WH_HOME_MOUNTS"] == r"a\b"

def test_display_name_that_the_runtimes_would_change_is_changed(world):
    # An existing worker must still start after an update.
    set_config(world, display_name="$HOME `id` box\\")
    result = run_start(world)
    (argv,) = runtime_calls(world, "start")
    assert env_file(argv)["WH_DISPLAY_NAME"] == "_HOME _id_ box_"
    assert "reporting it as _HOME _id_ box_" in result.stderr

@pytest.mark.parametrize("suffix", ["$HOME", "`id`", "\\", "a\\\\b", 'a\\"b'])
def test_other_values_that_the_runtimes_would_change_are_refused(world, suffix):
    set_config(world, registration_url="http://100.64.0.1:12888/" + suffix)
    result = run_start(world)
    assert result.returncode == 1 and "WH_REGISTRATION_URL cannot contain" in result.stderr
    assert runtime_calls(world, "start") == []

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


def fakeroot_host(world, *, suid: str = "0", subuid: bool = True, subgid: bool = True, setuid_starter: bool = False) -> dict[str, str]:
    """Env for a host whose runtime reports SUID build `suid` and the given subordinate ranges."""
    user = pwd.getpwuid(os.getuid()).pw_name
    libexec = world["tmp"] / "libexec"
    starter = libexec / "apptainer" / "bin" / "starter-suid"
    starter.parent.mkdir(parents=True, exist_ok=True)
    starter.write_text("")
    starter.chmod(0o4755 if setuid_starter else 0o755)
    subuid_file = world["tmp"] / "subuid"
    subgid_file = world["tmp"] / "subgid"
    subuid_file.write_text(f"other:100000:65536\n{user}:165536:65536\n" if subuid else "other:100000:65536\n")
    subgid_file.write_text(f"{os.getuid()}:165536:65536\n" if subgid else "")
    return {
        "FAKE_SUID_INSTALL": suid,
        "FAKE_LIBEXEC": str(libexec),
        "WH_SUBUID_FILE": str(subuid_file),
        "WH_SUBGID_FILE": str(subgid_file),
    }


def started_with_fakeroot(world, result) -> bool:
    (argv,) = runtime_calls(world, "start")
    return "--fakeroot" in argv


def test_rootless_runtime_with_subordinate_ranges_uses_fakeroot(world):
    result = run_start(world, **fakeroot_host(world))
    assert result.returncode == 1, result.stderr
    assert started_with_fakeroot(world, result)
    assert "fakeroot: on (apptainer runtime is rootless" in result.stderr


@pytest.mark.parametrize("host", [
    {"suid": "1", "setuid_starter": True},
    {"subuid": False},
    {"subgid": False},
])
def test_auto_mode_skips_fakeroot(world, host):
    result = run_start(world, **fakeroot_host(world, **host))
    assert result.returncode == 1, result.stderr
    assert not started_with_fakeroot(world, result)
    assert "fakeroot: off" in result.stderr
    (argv,) = runtime_calls(world, "start")
    assert env_file(argv)["SSH_USER"] == pwd.getpwuid(os.getuid()).pw_name


def test_suid_build_without_setuid_starter_is_rootless(world):
    result = run_start(world, **fakeroot_host(world, suid="1", setuid_starter=False))
    assert started_with_fakeroot(world, result)


def test_setuid_disabled_in_config_is_rootless(world):
    conf = world["tmp"] / "apptainer.conf"
    conf.write_text("allow setuid = no\n")
    host = fakeroot_host(world, suid="1", setuid_starter=True)
    result = run_start(world, FAKE_CONF=str(conf), **host)
    assert started_with_fakeroot(world, result)


def test_unknown_runtime_privilege_skips_fakeroot(world):
    host = fakeroot_host(world)
    del host["FAKE_SUID_INSTALL"]
    result = run_start(world, **host)
    assert not started_with_fakeroot(world, result)
    assert "runtime is unknown" in result.stderr


@pytest.mark.parametrize(("value", "expected"), [("1", True), ("0", False)])
def test_wh_fakeroot_overrides_detection(world, value, expected):
    host = fakeroot_host(world, suid="1", setuid_starter=True) if expected else fakeroot_host(world)
    result = run_start(world, WH_FAKEROOT=value, **host)
    assert result.returncode == 1, result.stderr
    assert started_with_fakeroot(world, result) is expected
    assert f"(WH_FAKEROOT={value})" in result.stderr


def test_invalid_wh_fakeroot_is_rejected(world):
    result = run_start(world, WH_FAKEROOT="maybe")
    assert result.returncode != 0
    assert runtime_calls(world, "start") == []


def test_fakeroot_logs_in_as_image_root(world):
    result = run_start(world, WH_FAKEROOT="1")
    assert result.returncode == 1, result.stderr
    (argv,) = runtime_calls(world, "start")
    wh_dir = Path(world["env"]["HOME"]) / f".local/share/wh-worker/state/{HOST}"
    # Tailscale SSH rejects uid-0 accounts under autogroup:nonroot, so the SSH user
    # is the image's root (allowed explicitly by the tag's SSH rule), not a mapped
    # host user name; no passwd/group is generated or bound.
    assert bind_args(argv) == [
        f"{wh_dir}:/var/lib/wh",
        f"{world['config'] / 'authkey'}:/etc/wh/authkey:ro",
        "/etc/machine-id:/etc/wh-host-machine-id:ro",
    ]
    assert not (wh_dir / "etc").exists()
    assert [call for call in read_calls(world["tmp"] / "calls.jsonl") if call[1] == "exec"] == []
    container_env = env_file(argv)
    assert [container_env[key] for key in ("SSH_USER", "USER", "LOGNAME")] == ["root"] * 3


def test_lease_mode_with_fakeroot(world):
    settings = make_lease(world)
    runtime_dir = settings.parent / "runtime"
    result = run_start(world, "--lease", str(settings), **fakeroot_host(world))
    assert result.returncode == 1, result.stderr
    (argv,) = runtime_calls(world, "start")
    assert "--fakeroot" in argv and "--contain" in argv
    assert argv[argv.index("--home") + 1] == f"{runtime_dir / 'home'}:/root"
    binds = bind_args(argv)
    assert binds[0] == f"{runtime_dir}:/var/lib/wh"
    assert not any(":/etc/passwd" in bind or ":/etc/group" in bind for bind in binds)
    assert f"{settings.parent / 'lease.token'}:/etc/wh/lease.token:ro" in binds
    container_env = env_file(argv)
    assert container_env["SSH_USER"] == "root"
    assert container_env["WH_LEASE_ID"] == "L42"


def test_runtime_path_from_worker_json_works_without_runtime_on_path(world):
    # systemd user units run with a minimal PATH (KW60995: /opt/singularity-3.8.1/bin missing).
    hidden = world["tmp"] / "opt" / "singularity" / "bin"
    hidden.mkdir(parents=True)
    (world["bin"] / "apptainer").rename(hidden / "apptainer")
    config = json.loads((world["config"] / "worker.json").read_text())
    config["runtime"] = str(hidden / "apptainer")
    (world["config"] / "worker.json").write_text(json.dumps(config))
    result = run_start(world)
    assert "need apptainer or singularity" not in result.stderr
    assert len(runtime_calls(world, "start")) == 1


def test_runtime_must_name_apptainer_or_singularity(world):
    config = json.loads((world["config"] / "worker.json").read_text())
    config["runtime"] = "/bin/sh"
    (world["config"] / "worker.json").write_text(json.dumps(config))
    result = run_start(world)
    assert result.returncode == 1
    assert "runtime must be apptainer, singularity or an absolute path" in result.stderr
