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


def render(public_url: str, token: str, kind: str = "persistent") -> str:
    return TEMPLATE.read_text().replace("{{PUBLIC_URL}}", public_url).replace("{{TOKEN}}", token).replace("{{KIND}}", kind)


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
            def do_GET(self):
                outer.requests.append((self.path, None))
                found = self.path == "/worker-update.sh" and status == 200
                self.send_response(200 if found else 404)
                self.end_headers()
                if found:
                    self.wfile.write(b'echo "updater ran with $# arguments"\n')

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
        # The temporary directory of every runtime: on the disk of the image, and not in use later.
        + '  pull) for d in "$APPTAINER_TMPDIR" "$SINGULARITY_TMPDIR" "$TMPDIR"; do\n'
        + '      [ -d "$d" ] && [ "$(dirname "$d")" = "$(dirname "$3")" ] || { echo "bad TMPDIR" >&2; exit 9; }; done\n'
        + '    echo part >"$TMPDIR/download"; [ "${FAKE_PULL_FAIL:-0}" = 0 ] || exit 1; echo sif >"$3" ;;\n'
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


def install(host, status: int, payload: dict, kind: str = "persistent", **env: str):
    server = FakeOrchestrator(status, payload)
    host["servers"].append(server)
    script = host["tmp"] / "install.sh"
    script.write_text(render(server.url, "tok_ABC123", kind))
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
    assert text.count("{{KIND}}") == 1

def files_of(host) -> dict[str, bytes]:
    return {str(path): path.read_bytes() for path in host["home"].rglob("*") if path.is_file()}

def test_install_over_an_existing_worker_only_updates_it(host):
    _, first = install(host, 200, bundle())
    assert first.returncode == 0, first.stderr
    before = files_of(host)
    server, result = install(host, 200, bundle(worker_id="another", hostname="wh-shared-another"))
    assert result.returncode == 0, result.stderr
    assert "updater ran with 0 arguments" in result.stdout
    assert server.requests == [("/worker-update.sh", None)]  # the token is not redeemed
    assert files_of(host) == before

def test_failed_updater_download_changes_nothing(host):
    install(host, 200, bundle())
    before = files_of(host)
    _, result = install(host, 500, {})
    assert result.returncode == 1
    assert "cannot download" in result.stderr
    assert files_of(host) == before

def test_new_worker_can_be_forced_over_an_existing_one(host):
    install(host, 200, bundle())
    _, result = install(host, 200, bundle(hostname="wh-shared-11111111"), WH_NEW_WORKER="1")
    assert result.returncode == 0, result.stderr
    config = json.loads((host["home"] / ".config/wh-worker/worker.json").read_text())
    assert config["worker_name"] == "wh-shared-11111111"

def test_ephemeral_install_does_not_update_the_persistent_worker(host):
    install(host, 200, bundle())
    server, _ = install(host, 409, {}, kind="ephemeral")
    assert [path for path, _ in server.requests] == ["/api/v1/install/tok_ABC123/redeem"]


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
        (d / "home").mkdir(parents=True)
        (d / "home/keep").write_text(d.name)

    _, res = install(host, 200, payload, WH_POOL_MEMORY_MAX="12G")
    assert res.returncode == 0, res.stderr
    assert not old_personal_state.exists()
    assert not old_pool_state.exists()
    assert (sibling / "home/keep").read_text() == "other-worker"
    kept = {path.read_text(): path for path in old_states(host, "home/keep")}
    assert set(kept) == {"wh-personal-old00000", "wh-pool-old00000"}
    # Each worker gets the command for its own files.
    state = host["home"] / ".local/share/wh-worker/state"
    assert f"mv -n {kept['wh-personal-old00000']} {state}/wh-personal-11111111/home/" in res.stderr
    assert f"mv -n {kept['wh-pool-old00000']} {state}/wh-pool-22222222/home/" in res.stderr
    # `bind-paths` would cost SingularityCE >= 4.4 its name server.
    assert {arg for call in calls(host, "apptainer") for arg in call if "no-mount" in arg} == {"--no-mount=cwd,hostfs"}
    (smoke_test,) = [call for call in calls(host, "apptainer") if "bwrap" in call]
    assert smoke_test[smoke_test.index("/dev/full") - 1] == "--bind"

    pool_cfg = host["home"] / ".config/wh-worker-pool"
    assert (pool_cfg / "authkey").read_text().strip() == "tskey-pool-1"
    assert (pool_cfg / "storages.json").is_symlink()
    unit_text = (host["home"] / ".config/systemd/user/wh-worker-pool.service").read_text()
    assert "MemoryMax=12G" in unit_text
    assert any("wh-worker-pool.service" in c for c in calls(host, "systemctl"))

    # When bwrap fails, personal installs cleanly and pool unit is skipped/removed.
    _, res2 = install(host, 200, payload, FAKE_BWRAP_FAIL="1", WH_NEW_WORKER="1")
    assert res2.returncode == 0, res2.stderr
    assert "skipping pool worker setup" in res2.stderr
    assert not (host["home"] / ".config/systemd/user/wh-worker-pool.service").exists()


def share_of(host) -> Path:
    return host["home"] / ".local/share/wh-worker"

def old_states(host, name: str = "") -> list[Path]:
    """The kept state directories, or the file `name` in each of them."""
    return sorted((share_of(host) / "old-state").glob(f"*/{name}" if name else "*"))

def install_with_files(host, hostname="wh-shared-old00000", **files: str) -> Path:
    """An installed worker whose state directory has these files."""
    config = host["home"] / ".config/wh-worker"
    config.mkdir(parents=True, exist_ok=True)
    (config / "worker.json").write_text(json.dumps({"worker_name": hostname}))
    unit = host["home"] / ".config/systemd/user/wh-worker.service"
    unit.parent.mkdir(parents=True, exist_ok=True)
    unit.write_text("old unit\n")
    state = share_of(host) / "state" / hostname
    for path, content in {"tailscale/state/tailscaled.state": "identity", "harness/ssh/l1/key": "key",
                          "harness/jobs/j1/output.log": "output", **files}.items():
        (state / path).parent.mkdir(parents=True, exist_ok=True)
        (state / path).write_text(content)
    return state

@pytest.mark.parametrize("hostname", ["wh-shared-old00000", "wh-shared-0a1b2c3d"])
def test_reinstall_keeps_the_files_of_users(host, hostname):
    """The second hostname is the one of the new worker."""
    state = install_with_files(host, hostname, **{
        "home/project one/a.py": "a", "home/.bashrc": "b", "work/tmp/t": "t", "overlay/upper/opt/x": "x"})
    (state / "overlay/work/work").mkdir(parents=True)
    (state / "home/empty").mkdir()
    (state / "home/evil\x1b[2J").write_text("")
    inode = (state / "home/project one/a.py").stat().st_ino
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    (old,) = old_states(host)
    assert old.name.startswith(f"{hostname}-20")
    assert (old / "home/project one/a.py").stat().st_ino == inode  # renamed, not copied
    assert [(old / name).read_text() for name in ("home/.bashrc", "work/tmp/t", "overlay/upper/opt/x")] == ["b", "t", "x"]
    assert (old / "harness/jobs/j1/output.log").exists()
    # Nothing that identifies the old worker is left, and the new one starts fresh.
    assert not (old / "tailscale").exists() and not (old / "harness/ssh").exists()
    new_home = share_of(host) / "state/wh-shared-0a1b2c3d/home"
    assert list(new_home.parent.iterdir()) == [new_home] and list(new_home.iterdir()) == []
    text = result.stderr
    assert f"{old}/home  (the home directory)" in text and "in home: project one, .bashrc" in text
    assert "\x1b" not in text and "empty" not in text.split("in home:")[1].splitlines()[0]
    command = next(line for line in text.splitlines() if " mv -n " in line).removeprefix("[wh-install]")
    subprocess.run(["bash", "-c", command], check=True)
    assert (new_home / "project one/a.py").read_text() == "a"

    # Again: the first copy stays, and the new home is kept as well.
    _, result = install(host, 200, bundle(), WH_NEW_WORKER="1")
    assert result.returncode == 0, result.stderr
    assert len(old_states(host)) == 2 and (old / "home/.bashrc").exists()
    assert [path.read_text() for path in old_states(host, "home/project one/a.py")] == ["a"]

def test_folders_of_other_container_users_get_a_command_that_can_move_them(host):
    state = install_with_files(host, **{"home/foreign one/a": "a", "home/own/a": "a"})
    (state / "home/foreign one").chmod(0o500)  # without write access, as a folder of a subordinate uid
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    (old,) = old_states(host)
    (old / "home/foreign one").chmod(0o700)
    share = share_of(host)
    assert f"  mv -n {old}/home/own {share}/state/wh-shared-0a1b2c3d/home/\n" in result.stderr
    assert (f"  {host['bin']}/apptainer exec --fakeroot --contain --bind {share}:/mnt {share}/images/wh-worker.sif"
            f" mv -n '/mnt/old-state/{old.name}/home/foreign one' /mnt/state/wh-shared-0a1b2c3d/home/\n") in result.stderr

def test_reinstall_twice_in_the_same_second_overwrites_nothing(host):
    for number in range(2):
        install_with_files(host, "wh-shared-0a1b2c3d", **{"home/number": str(number)})
        script = "import time, runpy, sys; time.strftime = lambda *_: 'TIME'; sys.argv = sys.argv[1:]; runpy.run_path(sys.argv[0], run_name='__main__')"
        source = TEMPLATE.read_text().split("cat >\"$work/old_state.py\" <<'PY'\n")[1].split("\nPY\n")[0]
        (host["tmp"] / "old_state.py").write_text(source)
        subprocess.run(["python3", "-c", script, str(host["tmp"] / "old_state.py"), "move", str(share_of(host)),
                        "wh-shared-0a1b2c3d:"], check=True)
    assert [path.name for path in old_states(host)] == ["wh-shared-0a1b2c3d-TIME", "wh-shared-0a1b2c3d-TIME-2"]
    assert sorted(path.read_text() for path in old_states(host, "home/number")) == ["0", "1"]

@pytest.mark.parametrize("fails", ["0", "1"])
def test_download_leaves_no_temporary_files(host, fails):
    images = share_of(host) / "images"
    (images / "wh-worker.sif.tmp.d").mkdir(parents=True)  # of a killed installer
    _, result = install(host, 200, bundle(), FAKE_PULL_FAIL=fails)
    assert result.returncode == int(fails), result.stderr
    assert [path.name for path in images.iterdir()] == ([] if fails == "1" else ["wh-worker.sif"])

@pytest.mark.parametrize("hostname", ["wh-shared-old00000", "wh-shared-0a1b2c3d"])
def test_undeletable_release_directory_does_not_stop_the_install(host, hostname):
    """A job with root in its container can leave files of another container user there."""
    install_with_files(host, hostname)
    releases = share_of(host) / "images/releases" / hostname
    (releases / "status/x").mkdir(parents=True)
    (releases / "status/x/file").write_text("x")
    (releases / "status/x").chmod(0o500)
    (releases / "installed").mkdir()
    (releases / "current").symlink_to("installed")
    for _ in range(2):
        _, result = install(host, 200, bundle(), WH_NEW_WORKER="1")
        assert result.returncode == 0, result.stderr
        assert f"WARNING: cannot delete all of {releases}" in result.stderr
        assert calls(host, "systemctl")[-1] == ["--user", "restart", "wh-worker.service"]
        # Nothing is left that the new worker would take for its own release.
        assert [path.name for path in releases.iterdir()] == ["status"]
        (host["home"] / ".config/wh-worker/worker.json").write_text(json.dumps({"worker_name": hostname}))

@pytest.mark.parametrize(("path", "message"), [
    ("results/run 1/a.csv", "other files in {old}: results"),
    ("harness/jobs/j1/output.log", "{old}/harness  (logs of jobs"),
    ("overlay/upper/opt/x", "{old}/overlay/upper  (changed system files)"),
    ("overlay/work/y", "other files"),
])
def test_file_at_any_other_place_is_kept_too(host, path, message):
    state = install_with_files(host)
    (state / "harness/jobs/j1/output.log").unlink()
    (state / path).parent.mkdir(parents=True, exist_ok=True)
    (state / path).write_text("only copy")
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    (old,) = old_states(host)
    assert (old / path).read_text() == "only copy"
    assert not (old / "tailscale").exists() and not (old / "harness/ssh").exists()
    assert "were kept" in result.stderr
    if message != "other files":
        assert message.format(old=old) in result.stderr

def test_reinstall_deletes_a_state_without_files_of_users(host):
    state = install_with_files(host)
    (state / "harness/jobs/j1/output.log").unlink()
    (state / "cache/uv").mkdir(parents=True)
    (state / "cache/uv/.lock").write_text("")  # of `uv cache prune` in entrypoint.sh
    for name in ("home/Work", "work/tmp", "overlay/upper/root", "overlay/work/work"):
        (state / name).mkdir(parents=True)
    (state / "overlay/work/work").chmod(0)  # as overlayfs leaves it
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    assert not state.exists() and old_states(host) == []
    assert "kept" not in result.stderr and "mv -n" not in result.stderr

def test_overlay_image_counts_as_files(host):
    install_with_files(host, **{"overlay.img": "ext3"})
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    assert [path.read_text() for path in old_states(host, "overlay.img")] == ["ext3"]
    assert "overlay.img  (changed system files" in result.stderr and "mv -n" not in result.stderr

def test_links_in_an_old_state_are_not_followed(host):
    outside = host["tmp"] / "outside"
    for name in ("ssh/key", "bin/x", "secret-name/x"):
        (outside / name).parent.mkdir(parents=True)
        (outside / name).write_text("untouched")
    state = install_with_files(host)
    shutil.rmtree(state / "harness")
    (state / "harness").symlink_to(outside)
    (state / "home").symlink_to(outside)
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    assert [(outside / name).read_text() for name in ("ssh/key", "bin/x", "secret-name/x")] == ["untouched"] * 3
    assert "secret-name" not in result.stderr
    # A state directory that an admin moved to another disk: only the link is moved.
    shutil.rmtree(share_of(host) / "state/wh-shared-0a1b2c3d")
    disk = host["tmp"] / "disk"
    (disk / "tailscale").mkdir(parents=True)
    (share_of(host) / "state/wh-shared-0a1b2c3d").symlink_to(disk)
    _, result = install(host, 200, bundle(), WH_NEW_WORKER="1")
    assert result.returncode == 0, result.stderr
    assert (disk / "tailscale").is_dir() and any(path.resolve() == disk for path in old_states(host))

@pytest.mark.parametrize("problem", ["file", "link", "unwritable"])
def test_failed_rename_changes_nothing(host, problem):
    state = install_with_files(host, **{"home/project/a.py": "a"})
    pool_config = host["home"] / ".config/wh-worker-pool"
    pool_config.mkdir()
    (pool_config / "worker.json").write_text(json.dumps({"worker_name": "wh-pool-old00000"}))
    pool_state = share_of(host) / "state/wh-pool-old00000"
    pool_state.mkdir()
    (share_of(host) / "start-wh.sh").write_text("old launcher\n")
    old_state = share_of(host) / "old-state"
    if problem == "file":
        old_state.write_text("")
    elif problem == "link":
        old_state.symlink_to(host["tmp"])
    else:
        pool_state.chmod(0o500)  # the personal worker is renamed first and has to come back
    pool = {"authkey": "k", "worker_id": "w", "worker_name": "p", "hostname": "wh-pool-22222222"}
    _, result = install(host, 200, bundle(pool=pool))
    pool_state.chmod(0o700)
    assert result.returncode == 1
    assert "cannot move the files of the previous worker" in result.stderr and "nothing was changed" in result.stderr
    assert (state / "home/project/a.py").read_text() == "a" and (state / "tailscale/state/tailscaled.state").exists()
    assert pool_state.is_dir()
    assert json.loads((host["home"] / ".config/wh-worker/worker.json").read_text()) == {"worker_name": "wh-shared-old00000"}
    assert not (host["home"] / ".config/wh-worker/authkey").exists()
    assert (host["home"] / ".config/systemd/user/wh-worker.service").read_text() == "old unit\n"
    assert (share_of(host) / "start-wh.sh").read_text() == "old launcher\n"
    assert list((share_of(host) / "images").iterdir()) == []
    assert not [call for call in calls(host, "systemctl") if call[1] in ("start", "restart", "enable", "disable")]

def test_reinstall_without_a_pool_does_not_touch_the_pool_worker(host):
    install_with_files(host)
    pool_config = host["home"] / ".config/wh-worker-pool"
    pool_config.mkdir()
    (pool_config / "worker.json").write_text(json.dumps({"worker_name": "wh-pool-1"}))
    share = share_of(host)
    kept = [share / "state/wh-pool-1/home/a", share / "state/wh-pool-1.env", share / "images/releases/wh-pool-1/x/wh-worker.sif"]
    for path in kept:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("pool")
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    assert [path.read_text() for path in kept] == ["pool"] * 3
    assert not [call for call in calls(host, "systemctl") if "wh-worker-pool.service" in call]

def test_old_name_that_is_no_hostname_is_not_used_in_paths(host):
    install_with_files(host, **{"home/a": "a"})
    (host["home"] / ".config/wh-worker/worker.json").write_text(json.dumps({"worker_name": ".."}))
    share = share_of(host)
    (share / "images").mkdir()
    (share / "images/other").write_text("untouched")
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    assert (share / "images/other").exists() and (share / "state/wh-shared-old00000/home/a").exists()

def test_failed_download_leaves_the_previous_worker_running(host):
    state = install_with_files(host, **{"home/a": "a"})
    _, result = install(host, 200, bundle(image="http://127.0.0.1:9/missing.sif"))
    assert result.returncode != 0
    assert (state / "home/a").exists() and (state / "tailscale/state/tailscaled.state").exists()
    assert calls(host, "systemctl") == [["--user", "show-environment"]]
    assert json.loads((host["home"] / ".config/wh-worker/worker.json").read_text()) == {"worker_name": "wh-shared-old00000"}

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
        "image": "oras://docker.io/xetaiz/wh-worker:forreal-sif",
        "overlay_size_mb": 20480, "home_mounts": [],
    }
    unit = host["home"] / ".config" / "systemd" / "user" / "wh-worker.service"
    assert unit.read_text() == SERVICE.read_text()

    (pull, inspect, _) = calls(host, "apptainer")
    # This image is older than the host files: the ones of the bundle stay.
    assert "cannot be updated from the web UI" in result.stderr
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


def test_install_ends_a_running_update_before_it_changes_files(host):
    releases = host["home"] / ".local/share/wh-worker/images/releases"
    releases.mkdir(parents=True)
    (releases / "update.id").write_text("x\n")
    drop_in = host["tmp"] / "run/systemd/user/wh-worker.service.d/zz-wh-update.conf"
    drop_in.parent.mkdir(parents=True)
    drop_in.write_text("[Service]\n")
    _, result = install(host, 200, bundle(), XDG_RUNTIME_DIR=str(host["tmp"] / "run"))
    assert result.returncode == 0, result.stderr
    assert calls(host, "systemctl")[1] == ["--user", "stop", "wh-worker-update.service"]
    assert ["--user", "disable", "wh-worker-update.service"] in calls(host, "systemctl")
    assert not (releases / "update.id").exists() and not drop_in.exists()

def test_host_files_come_from_the_image(host):
    files = host["tmp"] / "host-files"
    files.mkdir()
    for name in ("start-wh.sh", "wh-pool-watch.py", "worker-update.sh"):
        (files / name).write_text(f"{name} of the image\n")
    fake = host["bin"] / "apptainer"
    fake.write_text(fake.read_text().replace("  exec) ", f"  exec) shift; while [ \"$1\" != tar ]; do shift; done; tar -cf - -C '{files}' \"${{@:6}}\" ;;\n  unused) "))
    _, result = install(host, 200, bundle())
    assert result.returncode == 0, result.stderr
    share_dir = host["home"] / ".local/share/wh-worker"
    for name in ("start-wh.sh", "wh-pool-watch.py", "worker-update.sh"):
        assert (share_dir / name).read_text() == f"{name} of the image\n"
        assert (share_dir / name).stat().st_mode & 0o100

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
