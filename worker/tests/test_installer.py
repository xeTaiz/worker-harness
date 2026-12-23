from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import threading
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from wh_test_helpers import RECORD_ARGV, WORKER_DIR, hermetic_env, read_calls, write_executable

TEMPLATE = WORKER_DIR / "install" / "install.sh.tmpl"
SERVICE = WORKER_DIR / "install" / "wh-worker.service.tmpl"
STORAGE_ID = str(uuid.uuid4())


def render(public_url: str, token: str) -> str:
    return TEMPLATE.read_text().replace("{{PUBLIC_URL}}", public_url).replace("{{TOKEN}}", token)


def bundle(**overrides):
    value = {
        "authkey": "tskey-auth-1",
        "tags": ["tag:wh-worker-shared"],
        "login_server": "https://hs.example",
        "orchestrator_registration_url": "http://100.64.0.1:12888",
        "worker_kind": "shared",
        "group_id": "g1",
        "worker_id": "0a1b2c3d-0000-4000-8000-000000000001",
        "worker_name": "box-1",
        "hostname": "wh-shared-0a1b2c3d",
        "image": "oras://docker.io/xetaiz/wh-worker:forreal-sif",
        "required_storages": [
            {"id": STORAGE_ID, "name": "datasets", "description": "", "marker": ".wh-storage"},
            {"id": str(uuid.uuid4()), "name": "archive", "description": "", "marker": ".wh-storage"},
        ],
        "files": {"start-wh.sh": "#!/bin/bash\necho start\n", "wh-worker.service": SERVICE.read_text()},
    }
    value.update(overrides)
    return value


class FakeOrchestrator:
    def __init__(self, status: int, payload: dict):
        self.requests: list[tuple[str, dict]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.requests.append((self.path, json.loads(body)))
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, format, *args):  # noqa: A002 - base class signature
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def host(tmp_path, fake_bin):
    for name in ("systemctl", "systemd-run"):
        write_executable(fake_bin / name, "#!/bin/bash\n" + RECORD_ARGV + '[ "${FAKE_NO_USER_SYSTEMD:-0}" = 1 ] && exit 1\nexit 0\n')
    # `apptainer pull --force DEST SRC` writes DEST; `inspect --startscript` shows the def's startscript.
    write_executable(
        fake_bin / "apptainer",
        "#!/bin/bash\n" + RECORD_ARGV
        + 'case "$1" in\n'
        + '  pull) echo sif >"$3" ;;\n'
        + '  inspect) [ "${FAKE_NO_STARTSCRIPT:-0}" = 1 ] || echo \'exec /usr/local/bin/wh-entrypoint "$@"\' ;;\n'
        + '  exec) [ "${FAKE_BWRAP_FAIL:-0}" = 1 ] && exit 1; exit 0 ;;\n'
        + "esac\n",
    )
    write_executable(fake_bin / "nvidia-smi", "#!/bin/sh\nprintf 'GPU 0: A\\nGPU 1: B\\nGPU 2: C\\n'\n")
    env = hermetic_env(tmp_path, fake_bin)
    servers: list[FakeOrchestrator] = []
    yield {"tmp": tmp_path, "env": env, "home": Path(env["HOME"]), "servers": servers, "bin": fake_bin}
    for server in servers:
        server.server.shutdown()
        server.server.server_close()


def install(host, status: int, payload: dict, **env: str):
    server = FakeOrchestrator(status, payload)
    host["servers"].append(server)
    script = host["tmp"] / "install.sh"
    script.write_text(render(server.url, "tok_ABC123"))
    # No terminal unless a test supplies answers (the real /dev/tty would block).
    env = {"WH_INSTALL_TTY": str(host["tmp"] / "no-tty"), **env}
    result = subprocess.run(["bash", str(script)], env={**host["env"], **env}, capture_output=True, text=True, timeout=60)
    return server, result


def calls(host, name: str) -> list[list[str]]:
    return [call[1:] for call in read_calls(host["tmp"] / "calls.jsonl") if call[0] == name]


def test_template_has_exactly_one_of_each_placeholder():
    text = TEMPLATE.read_text()
    assert text.count("{{PUBLIC_URL}}") == 1
    assert text.count("{{TOKEN}}") == 1


def test_rendered_installer_is_valid_bash(tmp_path):
    script = tmp_path / "install.sh"
    script.write_text(render("https://wh.example", "tok"))
    subprocess.run(["bash", "-n", str(script)], check=True)


def test_pool_install_preserves_sibling_state_and_handles_bwrap_failure(host):
    pool_unit = (WORKER_DIR / "install" / "wh-worker-pool.service.tmpl").read_text()
    watch_src = (WORKER_DIR / "wh-pool-watch.py").read_text()
    payload = bundle(
        worker_kind="personal",
        hostname="wh-personal-11111111",
        files={
            "start-wh.sh": "#!/bin/bash\necho start\n",
            "wh-worker.service": SERVICE.read_text(),
            "wh-worker-pool.service": pool_unit,
            "wh-pool-watch.py": watch_src,
        },
        pool={
            "authkey": "tskey-pool-1",
            "tags": ["tag:wh-pool-alice"],
            "worker_kind": "pool",
            "worker_id": "22222222-0000-4000-8000-000000000001",
            "worker_name": "box-1-pool",
            "hostname": "wh-pool-22222222",
        },
    )
    # Seed old personal and pool worker configs + state dirs plus an unrelated sibling dir.
    old_personal_cfg = host["home"] / ".config/wh-worker"
    old_pool_cfg = host["home"] / ".config/wh-worker-pool"
    old_personal_cfg.mkdir(parents=True, exist_ok=True)
    old_pool_cfg.mkdir(parents=True, exist_ok=True)
    (old_personal_cfg / "worker.json").write_text(json.dumps({"worker_name": "wh-personal-old00000"}))
    (old_pool_cfg / "worker.json").write_text(json.dumps({"worker_name": "wh-pool-old00000"}))
    old_personal_state = host["home"] / ".local/share/wh-worker/state/wh-personal-old00000"
    old_pool_state = host["home"] / ".local/share/wh-worker/state/wh-pool-old00000"
    sibling = host["home"] / ".local/share/wh-worker/state/other-worker"
    for d in (old_personal_state, old_pool_state, sibling):
        d.mkdir(parents=True)
    (sibling / "keep").write_text("alive")

    _, res = install(host, 200, payload, WH_POOL_MEMORY_MAX="12G")
    assert res.returncode == 0, res.stderr
    assert not old_personal_state.exists()
    assert not old_pool_state.exists()
    assert (sibling / "keep").read_text() == "alive"

    pool_cfg = host["home"] / ".config/wh-worker-pool"
    assert (pool_cfg / "authkey").read_text().strip() == "tskey-pool-1"
    assert (pool_cfg / "storages.json").is_symlink()
    unit_text = (host["home"] / ".config/systemd/user/wh-worker-pool.service").read_text()
    assert "MemoryMax=12G" in unit_text
    assert any("wh-worker-pool.service" in c for c in calls(host, "systemctl"))

    # When bwrap fails, personal installs cleanly and pool unit is skipped/removed.
    _, res2 = install(host, 200, payload, FAKE_BWRAP_FAIL="1")
    assert res2.returncode == 0, res2.stderr
    assert "skipping pool worker setup" in res2.stderr
    assert not (host["home"] / ".config/systemd/user/wh-worker-pool.service").exists()


def test_persistent_install_redeems_writes_files_and_starts_unit(host):
    share = host["tmp"] / "datasets"
    share.mkdir()
    (share / ".wh-storage").write_text(STORAGE_ID + "\n")
    config = host["home"] / ".config" / "wh-worker"
    config.mkdir(parents=True)
    (config / "storages.json").write_text(json.dumps([{"name": "datasets", "host_path": str(share)}]))

    server, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr

    ((path, body),) = server.requests
    assert path == "/api/v1/install/tok_ABC123/redeem"
    assert body["hostname"]
    machine_id = Path("/etc/machine-id").read_text().strip()
    assert body["machine_id_hash"] == hashlib.sha256(machine_id.encode()).hexdigest()

    share_dir = host["home"] / ".local" / "share" / "wh-worker"
    assert (share_dir / "start-wh.sh").read_text() == "#!/bin/bash\necho start\n"
    assert (share_dir / "start-wh.sh").stat().st_mode & 0o100
    assert (config / "authkey").read_text().strip() == "tskey-auth-1"
    assert (config / "authkey").stat().st_mode & 0o077 == 0
    worker = json.loads((config / "worker.json").read_text())
    assert worker == {
        "worker_id": "0a1b2c3d-0000-4000-8000-000000000001",
        "worker_name": "wh-shared-0a1b2c3d", "display_name": "box-1",
        "registration_url": "http://100.64.0.1:12888",
        "login_server": "https://hs.example",
        "authkey_file": str(config / "authkey"),
        "runtime": str(host["bin"] / "apptainer"),
        "overlay_size_mb": 20480, "home_mounts": [],
    }
    unit = host["home"] / ".config" / "systemd" / "user" / "wh-worker.service"
    assert unit.read_text() == SERVICE.read_text()

    (pull, inspect) = calls(host, "apptainer")
    # oras:// (the SIF with a startscript) is pulled as-is.
    assert pull == ["pull", "--force", str(share_dir / "images" / "wh-worker.sif.tmp"),
                    "oras://docker.io/xetaiz/wh-worker:forreal-sif"]
    assert inspect == ["inspect", "--startscript", str(share_dir / "images" / "wh-worker.sif.tmp")]
    assert (share_dir / "images" / "wh-worker.sif").exists()
    systemctl = calls(host, "systemctl")
    assert ["--user", "enable", "wh-worker.service"] in systemctl
    assert systemctl[-1] == ["--user", "restart", "wh-worker.service"]
    assert calls(host, "systemd-run") == []

    assert f"datasets: {share} -> /data/datasets" in result.stderr
    assert "MISSING storages" in result.stderr and "archive" in result.stderr
    assert json.loads((config / "storages.json").read_text()) == [{"name": "datasets", "host_path": str(share)}]


def test_installer_asks_for_storage_paths_and_verifies_markers(host):
    share = host["tmp"] / "mnt-elsewhere" / "datasets-share"
    share.mkdir(parents=True)
    (share / ".wh-storage").write_text(STORAGE_ID + "\n")
    wrong = host["tmp"] / "wrong"
    wrong.mkdir()
    answers = host["tmp"] / "answers"
    # datasets: first a directory without the marker (re-asked), then the right one; archive: skipped.
    answers.write_text(f"{wrong}\n{share}\n\n")
    _, result = install(host, 200, bundle(), WH_INSTALL_TTY=str(answers))
    assert result.returncode == 0, result.stderr
    assert f"{wrong}/.wh-storage holds nothing, expected {STORAGE_ID}" in result.stderr
    config = host["home"] / ".config" / "wh-worker"
    assert json.loads((config / "storages.json").read_text()) == [{"name": "datasets", "host_path": str(share)}]
    assert "MISSING storages (worker will report degraded): archive" in result.stderr


def test_installer_suggests_found_mount_without_terminal(host):
    share = host["home"] / "mnt" / "ds"
    share.mkdir(parents=True)
    (share / ".wh-storage").write_text(STORAGE_ID + "\n")
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    config = host["home"] / ".config" / "wh-worker"
    assert json.loads((config / "storages.json").read_text()) == [{"name": "datasets", "host_path": str(share)}]


def test_ephemeral_install_launches_transient_unit_with_walltime(host):
    lease = {"id": "L7", "worker_id": "wid-7", "spec": {"name": "x", "launcher": "local", "gpu_count": 2, "walltime_seconds": 7200}}
    payload = bundle(tags=["tag:wh-ephemeral"], worker_kind="ephemeral", worker_name="my lease",
                     worker_id="wid-7", hostname="wh-ephemeral-0b1c2d3e",
                     lease_token="whl_secret", lease=lease, required_storages=[])
    server, result = install(host, 201, payload)
    assert result.returncode == 0, result.stderr

    share_dir = host["home"] / ".local" / "share" / "wh-worker"
    run_dir = share_dir / "leases" / "L7"
    settings = json.loads((run_dir / "settings.json").read_text())
    assert settings == {
        "lease_id": "L7", "worker_id": "wid-7", "worker_name": "wh-ephemeral-0b1c2d3e",
        "registration_url": "http://100.64.0.1:12888", "login_server": "https://hs.example",
        "authkey_file": str(run_dir / "authkey"),
        "lease_token_file": str(run_dir / "lease.token"), "gpu_count": 2,
        "walltime_seconds": 7200, "cuda_visible_devices": "0,1",
        "runtime": str(host["bin"] / "apptainer"),
    }
    assert (run_dir / "lease.token").read_text().strip() == "whl_secret"
    assert not (host["home"] / ".config" / "wh-worker" / "worker.json").exists()

    ((run),) = calls(host, "systemd-run")
    assert run == [
        "--user", "--collect", "--unit", "wh-ephemeral-L7", "--property=RuntimeMaxSec=7200",
        str(share_dir / "start-wh.sh"), str(share_dir / "images" / "wh-worker.sif"),
        "--lease", str(run_dir / "settings.json"),
    ]
    assert ["--user", "show-environment"] in calls(host, "systemctl")
    assert [call for call in calls(host, "systemctl") if call != ["--user", "show-environment"]] == []


def test_ephemeral_gpu_lease_larger_than_host_fails(host):
    lease = {"id": "L8", "spec": {"gpu_count": 4, "walltime_seconds": 60}}
    _, result = install(host, 200, bundle(lease=lease, lease_token="t"))
    assert result.returncode != 0
    assert calls(host, "systemd-run") == []


def test_unreachable_sif_url_aborts_before_starting_worker(host):
    _, result = install(host, 200, bundle(image="http://127.0.0.1:9/missing.sif"))
    assert result.returncode != 0
    assert calls(host, "apptainer") == []
    assert calls(host, "systemctl") == [["--user", "show-environment"]]


def test_rejected_token_stops_before_any_change(host):
    _, result = install(host, 410, {"detail": {"code": "TOKEN_USED", "message": "used"}})
    assert result.returncode != 0
    assert "TOKEN_USED" in result.stderr
    assert not (host["home"] / ".local").exists()
    assert calls(host, "apptainer") == [] and calls(host, "systemctl") == [["--user", "show-environment"]]


@pytest.mark.parametrize("field", ["login_server", "worker_id", "hostname"])
def test_incomplete_bundle_is_rejected(host, field):
    payload = bundle()
    del payload[field]
    _, result = install(host, 200, payload)
    assert result.returncode != 0
    assert field in result.stderr
    assert ["--user", "enable", "wh-worker.service"] not in calls(host, "systemctl")


@pytest.mark.parametrize("missing", ["apptainer", "systemd-user"])
def test_host_prerequisites_are_checked_before_the_token_is_redeemed(host, missing):
    env = {}
    if missing == "apptainer":
        # PATH with only the tools the installer needs before redeeming, so a
        # real apptainer on this host cannot satisfy the check.
        isolated = host["tmp"] / "isolated-bin"
        isolated.mkdir()
        for tool in ("bash", "curl", "python3", "mktemp", "rm", "tr", "id", "hostname", "head", "cat"):
            found = shutil.which(tool)
            if found:
                (isolated / tool).symlink_to(found)
        for tool in ("systemctl", "systemd-run"):
            (isolated / tool).symlink_to(host["tmp"] / "bin" / tool)
        env["PATH"] = str(isolated)
    else:
        env["FAKE_NO_USER_SYSTEMD"] = "1"
    server, result = install(host, 200, bundle(), **env)
    assert result.returncode != 0
    assert server.requests == []  # the token was never redeemed
    assert ("apptainer" if missing == "apptainer" else "systemd user instance") in result.stderr


def test_image_without_startscript_is_not_installed(host):
    _, result = install(host, 200, bundle(image="xetaiz/wh-worker:forreal"), FAKE_NO_STARTSCRIPT="1")
    assert result.returncode != 0
    assert "startscript" in result.stderr
    share_dir = host["home"] / ".local" / "share" / "wh-worker"
    assert not (share_dir / "images" / "wh-worker.sif").exists()
    assert not (share_dir / "images" / "wh-worker.sif.tmp").exists()
    assert ["--user", "restart", "wh-worker.service"] not in calls(host, "systemctl")


def test_persistent_install_asks_for_local_disks_cache_and_home_folders(host):
    share = host["tmp"] / "datasets"
    share.mkdir()
    (share / ".wh-storage").write_text(STORAGE_ID + "\n")
    disk = host["tmp"] / "nvme"
    disk.mkdir()
    for folder in ("Work", "Documents", ".ssh"):
        (host["home"] / folder).mkdir()
    answers = host["tmp"] / "answers"
    # storage path; local disk name, path, done; cache mount point, default subdir; home folders.
    answers.write_text(f"{share}\nscratch\n{disk}\n\n/data/datasets\n\nWork\n")
    payload = bundle(worker_kind="personal", required_storages=bundle()["required_storages"][:1])
    _, result = install(host, 200, payload, WH_INSTALL_TTY=str(answers))
    assert result.returncode == 0, result.stderr
    config = host["home"] / ".config" / "wh-worker"
    assert json.loads((config / "storages.json").read_text()) == [
        {"name": "datasets", "host_path": str(share)},
        {"name": "scratch", "host_path": str(disk), "local": True},
        {"cache": "/data/datasets/.wh-cache/wh-shared-0a1b2c3d"},
    ]
    assert json.loads((config / "worker.json").read_text())["home_mounts"] == ["Work"]
    # Hidden folders are never offered.
    assert "Documents" in result.stderr and ".ssh" not in result.stderr


def test_without_terminal_home_mounts_default_to_none_and_local_config_is_kept(host):
    disk = host["tmp"] / "nvme"
    disk.mkdir()
    (host["home"] / "Work").mkdir()
    config = host["home"] / ".config" / "wh-worker"
    config.mkdir(parents=True)
    kept = [{"name": "scratch", "host_path": str(disk), "local": True}, {"cache": "/local/scratch/cache"}]
    (config / "storages.json").write_text(json.dumps(kept))
    _, result = install(host, 200, bundle(worker_kind="personal", required_storages=[]))
    assert result.returncode == 0, result.stderr
    assert json.loads((config / "storages.json").read_text()) == kept
    assert json.loads((config / "worker.json").read_text())["home_mounts"] == []


def test_shared_install_does_not_offer_home_folders(host):
    (host["home"] / "Work").mkdir()
    answers = host["tmp"] / "answers"
    answers.write_text("\n\n\n")
    _, result = install(host, 200, bundle(required_storages=[]), WH_INSTALL_TTY=str(answers))
    assert result.returncode == 0, result.stderr
    assert "home folders" not in result.stderr
    worker = json.loads((host["home"] / ".config" / "wh-worker" / "worker.json").read_text())
    assert worker["home_mounts"] == []
