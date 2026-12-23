"""Image updates: start-wh.sh on request of the daemon, and worker-update.sh for the first one."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from wh_test_helpers import WORKER_DIR, read_calls

FAKE_HOST = Path(__file__).with_name("fake_host.py")
UPDATE_SCRIPT = WORKER_DIR / "install" / "worker-update.sh"
PERSONAL, POOL = "wh-personal-1", "wh-pool-1"
UPDATE_ID, OTHER_ID = "0a1b2c3d-0000-4000-8000-000000000001", "0a1b2c3d-0000-4000-8000-000000000002"
# A launcher from before remote updates: it starts the image that it is given.
OLD_LAUNCHER = """#!/usr/bin/env bash
instance=wh-personal-1
if [ "${2:-}" = --pool ]; then instance=wh-pool-1; fi
wh_dir="$HOME/.local/share/wh-worker/state/$instance"
mkdir -p "$wh_dir"
: >"$wh_dir/container.env"
trap 'apptainer instance stop "$instance"; exit 143' TERM
apptainer instance start --env-file "$wh_dir/container.env" --bind "$wh_dir:/var/lib/wh" "$1" "$instance"
while true; do sleep 0.05; done
"""


def eventually(condition, what: str | Callable[[], str], timeout: float = 30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(0.02)
    raise AssertionError(f"timeout: {what() if callable(what) else what}")


class Host:
    """A host with an installed worker, in a temporary home."""

    def __init__(self, tmp_path: Path, launcher: str | None = None) -> None:
        self.home = tmp_path / "home"
        self.fake = tmp_path / "fake"
        self.share = self.home / ".local/share/wh-worker"
        self.units: list[str] = []
        bin_dir = self.fake / "bin"
        bin_dir.mkdir(parents=True)
        for name in ("apptainer", "systemctl", "mv", "ln", "rm", "sync"):
            (bin_dir / name).symlink_to(FAKE_HOST)
        for name in ("nvidia-smi", "loginctl"):
            (bin_dir / name).write_text("#!/bin/sh\nexit 1\n")
            (bin_dir / name).chmod(0o755)
        self.env = {
            "PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(self.home), "FAKE": str(self.fake), "LANG": "C.UTF-8",
            "XDG_RUNTIME_DIR": str(tmp_path / "run"), "WH_UPDATE_RETRY_SECONDS": "0.05", "WH_WORK_CHECK_SECONDS": "0",
            "WH_SUPERVISE_INTERVAL": "0.05", "WH_UPDATE_POLL_SECONDS": "0.1", "WH_UPDATE_HEALTH_SECONDS": "2",
            "WH_UPDATE_START_SECONDS": "3",
        }
        (self.share / "images").mkdir(parents=True)
        self.write_image(self.share / "images/wh-worker.sif", "old")
        self.publish("new")
        if launcher is None:
            for path in (WORKER_DIR / "start-wh.sh", WORKER_DIR / "wh-pool-watch.py", UPDATE_SCRIPT):
                shutil.copy(path, self.share)
        else:
            (self.share / "start-wh.sh").write_text(launcher)
            (self.share / "start-wh.sh").chmod(0o755)
        self.launchers: list[subprocess.Popen[bytes]] = []

    def add_worker(self, instance: str) -> None:
        pool = instance == POOL
        config = self.home / ".config" / ("wh-worker-pool" if pool else "wh-worker")
        config.mkdir(parents=True)
        (config / "authkey").write_text("key\n")
        (config / "worker.json").write_text(json.dumps({
            "worker_id": f"id-{instance}", "worker_name": instance, "registration_url": "http://100.64.0.1:12888",
            "login_server": "https://hs.example", "authkey_file": str(config / "authkey"),
            "runtime": str(self.fake / "bin/apptainer"), "image": "oras://example.com/worker:tag",
        }))
        unit = "wh-worker-pool.service" if pool else "wh-worker.service"
        unit_dir = self.home / ".config/systemd/user"
        unit_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy(WORKER_DIR / "install" / f"{unit}.tmpl", unit_dir / unit)
        self.units.append(unit)

    @staticmethod
    def write_image(path: Path, name: str, **properties) -> None:
        path.write_text(json.dumps({"name": name, **properties}))

    def publish(self, name: str, **properties) -> None:
        self.write_image(self.fake / "registry", name, **properties)

    def releases(self, instance: str = PERSONAL) -> Path:
        return self.share / "images/releases" / instance

    def wh_dir(self, instance: str = PERSONAL) -> Path:
        return self.share / "state" / instance

    def result(self, instance: str = PERSONAL) -> dict[str, str]:
        try:
            return json.loads((self.releases(instance) / "result.json").read_text())
        except FileNotFoundError:
            return {}

    def running(self, instance: str = PERSONAL) -> str | None:
        try:
            return json.loads((self.fake / "instances" / instance).read_text())["image"]
        except (FileNotFoundError, ValueError):
            return None

    def calls(self, *prefix: str) -> list[list[str]]:
        return [call for call in read_calls(self.fake / "calls") if call[:len(prefix)] == list(prefix)]

    def systemctl(self, *args: str) -> None:
        subprocess.run([str(self.fake / "bin/systemctl"), "--user", *args], env=self.env, check=False)

    def start(self, instance: str = PERSONAL) -> subprocess.Popen[bytes]:
        """Start the launcher as the unit does. Its PID must survive an update."""
        env = dict(self.env)
        command = ["bash", str(self.share / "start-wh.sh"), str(self.share / "images/wh-worker.sif")]
        if instance == POOL:
            env["WH_CONFIG_DIR"] = str(self.home / ".config/wh-worker-pool")
            command.append("--pool")
        with open(self.fake / f"launcher-{instance}.log", "ab") as output:
            process = subprocess.Popen(command, env=env, stdout=output, stderr=output)
        self.launchers.append(process)
        (self.fake / "launcher.pid").write_text(str(process.pid))
        return process

    def log(self, instance: str = PERSONAL) -> str:
        return (self.fake / f"launcher-{instance}.log").read_text()

    def request(self, instance: str = PERSONAL, extra: str = "") -> str:
        update_id = str(uuid.uuid4())
        path = self.wh_dir(instance) / "update-requested"
        temporary = path.with_name("request.tmp")
        temporary.write_text(f"{update_id}\n{extra}")
        temporary.replace(path)
        return update_id

    def finished(self, update_id: str, instance: str = PERSONAL) -> dict[str, str]:
        def done():
            result = self.result(instance)
            return result if result.get("id") == update_id and result["status"] != "installing" else None
        return eventually(done, lambda: f"end of the update; {self.log(instance)}")

    def unit_log(self) -> str:
        return "".join(f"== {path.name}\n{path.read_text()}" for path in self.fake.glob("log-*"))

    def boot(self) -> None:
        """After a reboot: no processes, no runtime directory, and systemd starts the enabled units."""
        (self.fake / "rebooting").unlink()
        shutil.rmtree(self.env["XDG_RUNTIME_DIR"], ignore_errors=True)
        for path in [*self.fake.glob("unit-*"), *(self.fake / "instances").glob("*")]:
            path.unlink()
        for unit in (*self.units, "wh-worker-update.service"):
            if unit in self.units or (self.fake / f"enabled-{unit}").exists():
                self.systemctl("start", unit)

    def close(self) -> None:
        for process in self.launchers:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
        for unit in ("wh-worker-update.service", *self.units):
            self.systemctl("stop", unit)
        shutil.rmtree(self.fake / "instances", ignore_errors=True)  # ends the fake containers


@pytest.fixture
def host(tmp_path):
    value = Host(tmp_path)
    value.add_worker(PERSONAL)
    yield value
    value.close()


@pytest.fixture
def old_host(tmp_path):
    value = Host(tmp_path, OLD_LAUNCHER)
    value.add_worker(PERSONAL)
    yield value
    value.close()


# ── Remote update by the launcher ────────────────────────────────────


def test_update_replaces_image_and_host_files_in_the_same_process(host):
    launcher = host.start()
    eventually(lambda: host.running() == "old", "first start")
    binds = json.loads((host.fake / "instances" / PERSONAL).read_text())["binds"]
    assert f"{host.releases()}/status:/etc/wh/update:ro" in binds
    result = host.finished(host.request())
    assert result["status"] == "succeeded"
    assert host.running() == "new"
    assert launcher.poll() is None  # the systemd main process
    eventually(lambda: len([p for p in host.releases().iterdir() if p.is_dir() and not p.is_symlink()]) == 2,
               "deletion of the old release")
    assert "# from new" in (host.share / "start-wh.sh").read_text()
    assert json.loads((host.share / "images/wh-worker.sif").read_text())["name"] == "new"

    # The next start uses the new image and does not repeat anything.
    launcher.terminate()
    assert launcher.wait(timeout=10) == 143
    host.start()
    eventually(lambda: host.running() == "new", "second start")
    assert len(host.calls("apptainer", "pull")) == 1


def test_same_image_does_not_restart_the_worker(host):
    host.publish("old")
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    result = host.finished(host.request())
    assert (result["status"], result["message"]) == ("succeeded", "the newest image already runs")
    assert len(host.calls("apptainer", "start")) == 1


@pytest.mark.parametrize(("image", "message"), [
    (None, "connection refused"),
    ({"startscript": False}, "no startscript"),
    ({"host_files": False}, "does not contain the host files"),
    ({"launcher": "if then\n"}, "broken start-wh.sh"),
])
def test_unusable_download_never_touches_the_running_worker(host, image, message):
    if image is None:
        (host.fake / "registry").unlink()
    else:
        host.publish("bad", **image)
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    update_id = host.request()
    result = host.finished(update_id)
    assert result["status"] == "failed" and message in result["message"]
    # The server may repeat the request: the failed update must not start again.
    (host.wh_dir() / "update-requested").write_text(update_id + "\n")
    eventually(lambda: not (host.wh_dir() / "update-requested").exists(), "repeated request")
    time.sleep(0.3)
    assert len(host.calls("apptainer", "pull")) == 1
    assert len(host.calls("apptainer", "start")) == 1 and host.calls("apptainer", "stop") == []


@pytest.mark.parametrize("image", [
    {"reports": False},
    {"starts": False},
    {"launcher": "#!/bin/bash\nexit 1\n"},
    {"ends": True, "reports": False},
])
def test_new_image_that_does_not_report_is_rolled_back(host, image):
    host.publish("new", **image)
    if "ends" in image:
        host.env["WH_UPDATE_HEALTH_SECONDS"] = "600"  # an ended entrypoint needs no waiting
    launcher = host.start()
    eventually(lambda: host.running() == "old", "first start")
    update_id = host.request()
    if "launcher" in image:
        # The new launcher ends the main process, so systemd starts the unit again.
        assert launcher.wait(timeout=20) == 1
        host.start()
    result = host.finished(update_id)
    assert result["status"] == "failed" and "the previous image is started again" in result["message"]
    eventually(lambda: host.running() == "old", "rollback")
    assert "# from new" not in (host.share / "start-wh.sh").read_text()
    time.sleep(0.3)
    assert host.running() == "old"
    assert len(host.calls("apptainer", "pull")) == 1


@pytest.mark.parametrize(("runtime", "needed"), [("apptainer", "6.3T"), ("singularity", "3.2T")])
def test_update_needs_enough_space(host, runtime, needed):
    (host.fake / "bin/singularity").symlink_to(FAKE_HOST)
    config = host.home / ".config/wh-worker/worker.json"
    config.write_text(json.dumps({**json.loads(config.read_text()), "runtime": str(host.fake / "bin" / runtime)}))
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    # Sparse: the installed image looks larger than any disk.
    image = host.share / "images/wh-worker.sif"
    image.unlink()
    with open(image, "wb") as stream:
        stream.truncate(3 * 2 ** 40)
    message = host.finished(host.request())["message"]
    assert f"not enough space in {host.releases()}: the download needs about {needed}," in message and "are free" in message
    assert host.calls(runtime, "pull") == [] and host.running() == "old"


def test_killed_download_leaves_no_temporary_files(host):
    (host.fake / "pull-seconds").write_text("30")
    launcher = host.start()
    eventually(lambda: host.running() == "old", "first start")
    update_id = host.request()
    eventually(lambda: (host.releases() / update_id / "tmp/download").exists(), "download")
    launcher.kill()
    launcher.wait()
    host.start()
    assert host.finished(update_id)["status"] == "failed"
    eventually(lambda: not (host.releases() / update_id).exists(), "cleaned up")


def test_busy_worker_is_not_stopped_until_it_is_idle(host):
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    (host.fake / f"work-{PERSONAL}").write_text("jobs=0 sessions=1\nsession pid=7 command=tmux")
    update_id = host.request()
    eventually(lambda: (host.releases() / update_id / "host.tar").exists() or
               (host.releases() / update_id / "wh_worker_daemon.py").exists(), "download")
    time.sleep(0.5)
    assert host.running() == "old" and host.result()["status"] == "installing"
    (host.fake / f"work-{PERSONAL}").unlink()
    assert host.finished(update_id)["status"] == "succeeded"


def test_work_that_starts_after_the_first_check_is_not_ended(host):
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    work = host.fake / f"work-{PERSONAL}"
    work.with_name(work.name + ".next").write_text("jobs=0 sessions=1\nsession pid=7 command=bash")
    update_id = host.request()
    eventually(lambda: len(host.calls("apptainer", "activity")) >= 4, "several checks")
    assert host.running() == "old" and host.calls("apptainer", "stop") == []
    work.unlink()
    assert host.finished(update_id)["status"] == "succeeded"


def test_limit_is_checked_again_directly_before_the_stop(host):
    """The two activity checks together take longer than the limit: jobs may run again."""
    host.env["WH_UPDATE_LIMIT_SECONDS"] = "3"
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    (host.fake / "activity-seconds").write_text("2")
    result = host.finished(host.request())
    assert result["status"] == "failed" and "the restart was not possible within" in result["message"]
    assert host.running() == "old" and host.calls("apptainer", "stop") == []


@pytest.mark.parametrize("seconds", [-50, 100])
def test_old_request_is_reported_as_failed(host, seconds):
    """100: the clock was set back."""
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    marker = host.wh_dir() / "update-requested"
    prepared = marker.with_name("prepared")
    prepared.write_text(f"{UPDATE_ID}\nforce\n")
    written = time.time() + seconds
    os.utime(prepared, (written, written))
    prepared.replace(marker)
    assert "not from the last 45 s" in host.finished(UPDATE_ID)["message"]
    assert host.calls("apptainer", "pull") == [] and host.running() == "old"


def test_busy_worker_ends_the_update_at_the_time_limit(host):
    host.env["WH_UPDATE_LIMIT_SECONDS"] = "2"
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    (host.fake / f"work-{PERSONAL}").write_text("jobs=1 sessions=0\njob pid=7 command=x")
    result = host.finished(host.request())
    assert result["status"] == "failed" and "jobs=1 sessions=0" in result["message"]
    (host.fake / f"work-{PERSONAL}").unlink()
    time.sleep(0.3)
    # Jobs may run again, so the worker must not be restarted now.
    assert host.calls("apptainer", "stop") == []


def test_slow_download_ends_at_the_time_limit(host):
    host.env["WH_UPDATE_LIMIT_SECONDS"] = "1"
    (host.fake / "pull-seconds").write_text("30")
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    result = host.finished(host.request(extra="force\n"))
    assert result["status"] == "failed" and "download took longer" in result["message"]
    assert host.calls("apptainer", "stop") == []


def test_force_does_not_wait_for_work(host):
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    (host.fake / f"work-{PERSONAL}").write_text("jobs=1 sessions=1\n")
    assert host.finished(host.request(extra="force\n"))["status"] == "succeeded"
    assert host.running() == "new"




@pytest.mark.parametrize("content", [
    "", "x\n", f"{UPDATE_ID} extra\n", f"{UPDATE_ID}\nforced\n", f"{UPDATE_ID}\nforce\noras://evil/image\n",
    f"{UPDATE_ID.upper()}\n", f"../../{UPDATE_ID}\n", f"$(touch pwned)\n{UPDATE_ID}\n", f"{UPDATE_ID}\x1b\n",
])
def test_hostile_marker_contents_are_ignored(host, content):
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    marker = host.wh_dir() / "update-requested"
    marker.write_text(content)
    eventually(lambda: not marker.exists(), "marker read")
    time.sleep(0.1)
    assert host.calls("apptainer", "pull") == [] and host.result() == {}


def test_links_and_pipes_in_wh_dir_are_not_followed(host):
    secret = host.home / "secret"
    secret.write_text(f"{UPDATE_ID}\n")
    wh_dir = host.wh_dir()
    wh_dir.mkdir(parents=True)
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    marker = wh_dir / "update-requested"
    marker.symlink_to(secret)
    eventually(lambda: not marker.is_symlink(), "link removed")
    os.mkfifo(marker)
    eventually(lambda: not marker.exists(), "pipe removed")
    marker.mkdir()
    eventually(lambda: not marker.exists(), "directory removed")
    marker.write_bytes(b"x" * 10_000_000)
    eventually(lambda: not marker.exists(), "large file removed")
    assert secret.read_text() == f"{UPDATE_ID}\n"
    assert host.calls("apptainer", "pull") == []
    assert host.finished(host.request())["status"] == "succeeded"


@pytest.mark.parametrize("kind", ["link", "file"])
def test_replaced_home_stops_the_start_and_names_the_repair(host, kind):
    wh_dir = host.wh_dir()
    (wh_dir / "moved by a job").mkdir(parents=True)
    (wh_dir / "moved by a job/thesis").write_text("of a user")
    if kind == "link":
        (wh_dir / "home").symlink_to(host.home)
    else:
        (wh_dir / "home").write_text("x")
    assert host.start().wait(timeout=20) == 1
    assert host.calls("apptainer", "start") == []
    line = next(line for line in host.log().splitlines() if "Repair on this host: " in line)
    repair = line.split("Repair on this host: ")[1].split("; systemctl --user restart wh-worker.service")[0]
    subprocess.run(["bash", "-ec", repair.replace("<the real directory>", "'moved by a job'")], check=True, capture_output=True)
    host.start()
    eventually(lambda: host.running() == "old", "start after the repair")
    assert (wh_dir / "home/thesis").read_text() == "of a user"


def undeletable(path: Path) -> Path:
    """As a directory of another container user: this user cannot delete what is in it."""
    (path / "x").mkdir(parents=True)
    (path / "x/file").write_text("x")
    (path / "x").chmod(0o500)
    return path


def test_replaced_home_ends_the_update_before_the_restart(host):
    """Neither version would start without the real home."""
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    (host.wh_dir() / "home").rename(host.wh_dir() / "x")
    (host.wh_dir() / "home").symlink_to(host.home)
    result = host.finished(host.request(extra="force\n"))
    assert result["status"] == "failed" and "home is a link or a file; the worker was not restarted" in result["message"]
    assert host.running() == "old" and host.calls("apptainer", "stop") == []


@pytest.mark.parametrize(("reports", "status", "image"), [(True, "succeeded", "new"), (False, "failed", "old")])
def test_link_that_is_moved_away_in_a_trial_leaves_a_working_version(host, reports, status, image):
    host.publish("new", reports=reports)
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    shutil.rmtree(host.wh_dir() / "work")
    (host.wh_dir() / "work").symlink_to(host.home)
    assert host.finished(host.request())["status"] == status
    eventually(lambda: host.running() == image, f"{image} image")
    assert (host.wh_dir() / "work").is_dir() and not (host.wh_dir() / "work").is_symlink()


def test_undeletable_markers_do_not_block_updates_and_stops(host):
    for name in ("stop-requested", "update-requested", "reported"):
        undeletable(host.wh_dir() / name)
    launcher = host.start()
    eventually(lambda: host.running() == "old", "first start")
    assert host.finished(host.request())["status"] == "succeeded"
    # Again, while the worker runs.
    marker = undeletable(host.wh_dir() / "update-requested")
    eventually(lambda: not marker.exists(), "marker moved away")
    host.publish("newer")
    assert host.finished(host.request())["status"] == "succeeded"
    (host.wh_dir() / "stop-requested").write_text("1\n")
    (host.fake / f"end-{PERSONAL}").touch()
    assert launcher.wait(timeout=20) == 0


def test_undeletable_leftovers_of_a_release_directory_do_not_matter(host):
    """What a reinstall cannot delete, see test_installer.py."""
    undeletable(host.releases() / "status")
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    assert host.finished(host.request())["status"] == "succeeded"


def test_container_cannot_take_the_permissions_of_the_status_directory_away(host):
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    status = host.releases() / "status"
    status.chmod(0)
    update_id = host.request()
    eventually(lambda: host.result().get("id") == update_id, "accepted")
    assert json.loads((status / "result.json").read_text())["id"] == update_id
    assert host.finished(update_id)["status"] == "succeeded"


def test_container_cannot_redirect_the_result(host):
    """Under --fakeroot a job can make the mounted status directory writable."""
    target = host.home / "target"
    target.write_text("untouched")
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    status = host.releases() / "status"
    for name in ("result.json", "result.json.tmp", ".status.new", ".result.new"):
        (status / name).symlink_to(target)
    (status / "$(touch pwned)").mkdir()
    (host.fake / f"work-{PERSONAL}").write_text("jobs=0 sessions=1\nsession pid=7 command=$(touch pwned)")
    update_id = host.request()
    eventually(lambda: host.result().get("status") == "installing" and not (status / "result.json").is_symlink(), "installing")
    # Now a directory that cannot be replaced by a rename, and a forged result.
    (status / "result.json").unlink()
    (status / "result.json/full").mkdir(parents=True)
    (host.fake / f"work-{PERSONAL}").unlink()
    assert host.finished(update_id)["status"] == "succeeded"
    assert json.loads((host.releases() / "status/result.json").read_text()) == host.result()
    assert target.read_text() == "untouched" and not list(host.home.rglob("pwned"))
    # The forged result of a container is never read by the host.
    (host.releases() / "status/result.json").write_text(json.dumps({"id": OTHER_ID, "status": "installing", "message": ""}))
    host.publish("newer")
    assert host.finished(host.request())["status"] == "succeeded"


def test_replaced_status_directory_is_not_followed(host):
    target = host.home / "target"
    target.mkdir()
    host.start()
    eventually(lambda: host.running() == "old", "first start")
    shutil.rmtree(host.releases() / "status")
    (host.releases() / "status").symlink_to(target)
    host.request()
    eventually(lambda: "cannot record the update" in host.log(), "refusal")
    assert list(target.iterdir()) == []
    host.launchers[-1].terminate()
    host.launchers[-1].wait(timeout=10)
    host.start()
    eventually(lambda: host.running() == "old", "second start")
    assert (host.releases() / "status").is_dir() and not (host.releases() / "status").is_symlink()


def interrupt_everywhere(run: Callable[[int], str | None]) -> list[str]:
    """Call `run(step)` for growing steps until it returns None: nothing was left to interrupt."""
    outcomes = []
    with ThreadPoolExecutor(8) as pool:
        for first in range(1, 200, 8):
            batch = list(pool.map(run, range(first, first + 8)))
            outcomes += [outcome for outcome in batch if outcome is not None]
            if None in batch:
                return outcomes
    raise AssertionError("the update never completed")


def test_kill_before_every_file_change_leaves_a_working_worker(tmp_path):
    def run(step: int) -> str | None:
        host = Host(tmp_path / str(step))
        host.add_worker(PERSONAL)
        try:
            launcher = host.start()
            eventually(lambda: host.running() == "old", "first start")
            (host.fake / "kill-at").write_text(f"{step} launcher")
            update_id = host.request()
            eventually(lambda: launcher.poll() is not None or (
                host.result().get("status") == "succeeded" and not (host.releases() / "trial").exists()
                and not (host.releases() / "installed").exists()), "end or kill")
            if launcher.poll() is None:
                return None
            # The unit starts again, after a reboot without a running instance.
            if step % 2:
                (host.fake / "instances" / PERSONAL).unlink(missing_ok=True)
            before = len(host.calls("apptainer", "start"))
            host.start()
            eventually(lambda: len(host.calls("apptainer", "start")) > before, "start after the kill")
            outcome = "not accepted"  # killed before the request was recorded
            if host.result():
                outcome = host.finished(update_id)["status"]
            expected = "new" if outcome == "succeeded" else "old"
            eventually(lambda: host.running() == expected, f"{expected} image after a kill at step {step}")
            assert host.launchers[-1].poll() is None, host.log()
            # A later update still works.
            host.publish("newer")
            assert host.finished(host.request())["status"] == "succeeded"
            assert host.running() == "newer"
            return outcome
        finally:
            host.close()

    outcomes = interrupt_everywhere(run)
    assert {"succeeded", "failed"} <= set(outcomes) and len(outcomes) > 10


def test_reboot_during_the_health_check_rolls_back(host):
    host.env["WH_UPDATE_HEALTH_SECONDS"] = "60"
    host.publish("new", reports=False)
    launcher = host.start()
    eventually(lambda: host.running() == "old", "first start")
    update_id = host.request()
    eventually(lambda: host.running() == "new", "trial")
    launcher.kill()
    launcher.wait()
    (host.fake / "instances" / PERSONAL).unlink()
    host.start()
    assert host.finished(update_id)["status"] == "failed"
    eventually(lambda: host.running() == "old", "rollback")


def test_personal_and_pool_worker_do_not_affect_each_other(host):
    host.add_worker(POOL)
    host.start(PERSONAL)
    pool = host.start(POOL)
    eventually(lambda: host.running(PERSONAL) == host.running(POOL) == "old", "first start")
    assert host.finished(host.request(PERSONAL), PERSONAL)["status"] == "succeeded"
    assert (host.running(PERSONAL), host.running(POOL)) == ("new", "old")

    # A restart of the pool worker still uses the image that it accepted.
    pool.terminate()
    pool.wait(timeout=10)
    pool = host.start(POOL)
    eventually(lambda: host.running(POOL) == "old", "pool restart")

    # A failed pool update rolls back only the pool worker.
    host.publish("bad", reports=False)
    assert host.finished(host.request(POOL), POOL)["status"] == "failed"
    eventually(lambda: host.running(POOL) == "old", "pool rollback")
    assert host.running(PERSONAL) == "new"
    assert host.share.joinpath("start-wh.sh").read_text().endswith("# from new\n")

    # Both at the same time.
    host.publish("newer")
    first, second = host.request(PERSONAL), host.request(POOL)
    assert host.finished(first, PERSONAL)["status"] == host.finished(second, POOL)["status"] == "succeeded"
    assert host.running(PERSONAL) == host.running(POOL) == "newer"


# ── End of the entrypoint ─────────────────────────────────────────────
# The instance stays when its startscript ends, see fake_host.py.


def end_entrypoint(host: Host) -> None:
    eventually(lambda: host.running() == "old", "first start")
    (host.fake / f"end-{PERSONAL}").touch()


def test_requested_stop_ends_the_launcher(host):
    launcher = host.start()
    eventually(lambda: host.running() == "old", "first start")
    # Work does not matter here: the orchestrator has given up this worker.
    (host.fake / f"work-{PERSONAL}").write_text("jobs=1 sessions=0")
    (host.wh_dir() / "stop-requested").write_text("1\n")
    end_entrypoint(host)
    assert launcher.wait(timeout=20) == 0
    assert host.running() is None


@pytest.mark.parametrize("marker", [None, "from before the start", "link"])
def test_dead_daemon_of_an_idle_worker_is_restarted_by_systemd(host, marker):
    """With exit code 0, which is only for a request to stop, systemd would not restart it."""
    if marker == "from before the start":
        host.wh_dir().mkdir(parents=True)
        (host.wh_dir() / "stop-requested").write_text("1\n")
    launcher = host.start()
    if marker == "link":
        eventually(lambda: host.running() == "old", "first start")
        (host.wh_dir() / "stop-requested").symlink_to(host.home / ".config/wh-worker/worker.json")
    end_entrypoint(host)
    assert launcher.wait(timeout=20) == 1
    assert host.running() is None and "has ended" in host.log()


@pytest.mark.parametrize("busy", ["jobs=1 sessions=0\njob pid=7 command=python3 wh_runner.py launch /j", ""])
def test_dead_daemon_does_not_end_the_work_of_others(host, busy):
    """`""`: the check in the container fails, so the launcher cannot know."""
    launcher = host.start()
    work = host.fake / f"work-{PERSONAL}"
    work.write_text(busy)
    end_entrypoint(host)
    eventually(lambda: len(host.calls("apptainer", "activity")) >= 3, "several checks")
    assert launcher.poll() is None and host.running() == "old"
    assert host.log().count("has ended") == 1 and (not busy or "pid=7" in host.log())
    work.unlink()
    assert launcher.wait(timeout=20) == 1


def test_sigterm_ends_a_launcher_that_waits_for_work(host):
    launcher = host.start()
    (host.fake / f"work-{PERSONAL}").write_text("jobs=1 sessions=0")
    end_entrypoint(host)
    eventually(lambda: host.calls("apptainer", "activity"), "check")
    launcher.terminate()
    assert launcher.wait(timeout=10) == 143 and host.running() is None


def test_unknown_pids_keep_the_worker_running(host):
    (host.fake / "no-pid").touch()
    launcher = host.start()
    end_entrypoint(host)
    time.sleep(0.5)
    assert launcher.poll() is None and host.log().count("cannot see the processes") == 1


def test_entrypoint_that_the_host_hides_is_not_taken_for_ended(host):
    (host.fake / "hide-processes").touch()
    launcher = host.start()
    eventually(lambda: "cannot see the processes" in host.log(), "search")
    time.sleep(0.3)
    assert launcher.poll() is None and host.running() == "old"
    assert host.finished(host.request())["status"] == "succeeded"
    # An entrypoint that really ends is still noticed in a trial.
    host.env["WH_UPDATE_HEALTH_SECONDS"] = "600"
    host.publish("bad", ends=True, reports=False)
    host.launchers[-1].terminate()
    host.launchers[-1].wait(timeout=10)
    host.start()
    eventually(lambda: host.running() == "new", "second start")
    assert "entrypoint of the new image has ended" in host.finished(host.request())["message"]


@pytest.mark.parametrize(("stop", "code"), [(True, 0), (False, 1)])
def test_lease_ends_with_its_daemon(host, stop, code):
    run_dir = host.home / "lease"
    run_dir.mkdir()
    for name in ("authkey", "lease.token"):
        (run_dir / name).write_text("x\n")
    (run_dir / "settings.json").write_text(json.dumps({
        "lease_id": "L1", "worker_name": "wh-ephemeral-1", "registration_url": "http://100.64.0.1:12888",
        "login_server": "https://hs.example", "authkey_file": str(run_dir / "authkey"),
        "lease_token_file": str(run_dir / "lease.token"), "walltime_seconds": 60,
    }))
    # A lease gets only this one file of the launcher.
    shutil.copy(WORKER_DIR / "start-wh.sh", run_dir)
    launcher = subprocess.Popen(
        ["bash", str(run_dir / "start-wh.sh"), str(host.share / "images/wh-worker.sif"), "--lease", str(run_dir / "settings.json")],
        env=host.env)
    host.launchers.append(launcher)
    eventually(lambda: host.running("wh-ephemeral-1") == "old", "start")
    if stop:
        (run_dir / "runtime/stop-requested").write_text("1\n")
    (host.fake / "end-wh-ephemeral-1").touch()
    assert launcher.wait(timeout=20) == code


# ── First update with worker-update.sh ───────────────────────────────

UPDATE_UNIT = "wh-worker-update.service"


def run_script(host: Host, *args: str) -> subprocess.CompletedProcess[str]:
    """As `curl ... | bash -s -- args`."""
    with open(UPDATE_SCRIPT) as script:
        pipe = subprocess.Popen(["cat"], stdin=script, stdout=subprocess.PIPE)
        result = subprocess.run(["bash", "-s", "--", *args], stdin=pipe.stdout, env=host.env,
                                capture_output=True, text=True, timeout=30)
        pipe.wait()
    return result


def state_of(host: Host, unit: str) -> dict[str, object]:
    try:
        return json.loads((host.fake / f"unit-{unit}").read_text())
    except FileNotFoundError:
        return {"ActiveState": "inactive"}


def script_ended(host: Host) -> str:
    """The log, when the update is over for good: it is not continued after a reboot."""
    root = host.share / "images/releases"
    eventually(lambda: not (root / "update.id").exists() and state_of(host, UPDATE_UNIT)["ActiveState"] == "inactive",
               lambda: f"end of worker-update.sh; {host.unit_log()}")
    assert not (host.fake / f"enabled-{UPDATE_UNIT}").exists()
    assert not list(Path(host.env["XDG_RUNTIME_DIR"]).rglob("*.conf"))
    return (root / "update.log").read_text()


def status(host: Host) -> str:
    return run_script(host, "--status").stdout


def start_units(host: Host) -> None:
    for unit in host.units:
        host.systemctl("restart", unit)
    for instance in (PERSONAL, POOL)[:len(host.units)]:
        eventually(lambda: host.running(instance) == "old", f"{instance} started")


def assert_old_installation(host: Host) -> None:
    assert (host.share / "start-wh.sh").read_text() == OLD_LAUNCHER
    assert json.loads((host.share / "images/wh-worker.sif").read_text())["name"] == "old"
    assert not (host.share / "worker-update.sh").exists()


def test_first_update_of_an_old_worker(old_host):
    old_host.add_worker(POOL)
    config = {path: path.read_text() for path in (old_host.home / ".config").rglob("worker.json")}
    start_units(old_host)
    keep = old_host.wh_dir() / "worker-state"
    keep.write_text("kept")
    result = run_script(old_host)
    assert result.returncode == 0, result.stderr
    assert "--status" in result.stdout and "tail -f" in result.stdout
    log = script_ended(old_host)
    assert old_host.running(PERSONAL) == old_host.running(POOL) == "new", log
    assert keep.read_text() == "kept" and all(path.read_text() == text for path, text in config.items())
    assert "finished" in status(old_host)
    assert old_host.result()["status"] == "succeeded"
    assert "# from new" in (old_host.share / "start-wh.sh").read_text()

    # Now the worker can be updated remotely, and a second run changes nothing.
    starts = len(old_host.calls("apptainer", "start"))
    assert run_script(old_host).returncode == 0
    assert "already up to date" in script_ended(old_host)
    assert len(old_host.calls("apptainer", "start")) == starts
    old_host.publish("newer")
    (old_host.fake / f"launcher-{PERSONAL}.log").touch()
    assert old_host.finished(old_host.request())["status"] == "succeeded"
    assert old_host.running() == "newer"


def test_first_update_waits_for_work_and_names_it(old_host):
    start_units(old_host)
    work = old_host.fake / f"work-{PERSONAL}"
    work.write_text("jobs=1 sessions=0\njob pid=77 started=2026-01-01T00:00:00Z command=python3 wh_runner.py launch /j\x1b[2J")
    assert run_script(old_host).returncode == 0
    text = eventually(lambda: "pid=77" in (s := status(old_host)) and s, "status")
    assert "started=2026-01-01T00:00:00Z command=python3 wh_runner.py" in text and "\x1b" not in text and "--force" in text
    # While it waits, a restart or crash of the worker still uses the old launcher.
    assert_old_installation(old_host)
    # A second run does not start a second update.
    again = run_script(old_host)
    assert again.returncode == 0 and "already running" in again.stdout
    assert old_host.running() == "old"
    forced = run_script(old_host, "--force")
    assert "will not wait" in forced.stdout
    log = script_ended(old_host)
    assert old_host.running() == "new", log


def test_first_update_checks_again_directly_before_the_restart(old_host):
    start_units(old_host)
    restarts = len(old_host.calls("systemctl", "restart", "wh-worker.service"))
    work = old_host.fake / f"work-{PERSONAL}"
    work.with_name(work.name + ".next").write_text("jobs=1 sessions=0\njob pid=77 command=x")
    assert run_script(old_host).returncode == 0
    eventually(lambda: "pid=77" in status(old_host), "waiting")
    assert len(old_host.calls("systemctl", "restart", "wh-worker.service")) == restarts
    work.unlink()
    script_ended(old_host)
    assert old_host.running() == "new"


BROKEN = [
    {"reports": False},
    {"ends": True, "reports": False},
    # Broken in a way that `bash -n` does not find.
    {"launcher": "#!/bin/bash\nexit 1\n"},
]


@pytest.mark.parametrize("image", BROKEN)
def test_first_update_rolls_back(old_host, image):
    old_host.publish("bad", **image)
    if "launcher" in image:
        old_host.env["WH_UPDATE_START_SECONDS"] = "600"  # two crashes are enough
    start_units(old_host)
    assert run_script(old_host).returncode == 0
    log = script_ended(old_host)
    eventually(lambda: old_host.running() == "old", f"rollback; {log}")
    assert f"last result of {PERSONAL}: failed:" in status(old_host)
    assert_old_installation(old_host)
    # The unit starts, and a good image can follow.
    start_units(old_host)
    old_host.publish("new")
    assert run_script(old_host).returncode == 0
    log = script_ended(old_host)
    assert old_host.running() == "new", log


def test_only_one_of_two_workers_fails(old_host):
    old_host.add_worker(POOL)
    old_host.publish("new", fails_for=POOL)
    start_units(old_host)
    assert run_script(old_host).returncode == 0
    log = script_ended(old_host)
    assert "failed" in log
    for _ in range(2):
        eventually(lambda: (old_host.running(PERSONAL), old_host.running(POOL)) == ("new", "old"),
                   lambda: old_host.unit_log())
        for unit in old_host.units:  # the same after a restart
            old_host.systemctl("restart", unit)
    assert not list((old_host.releases(POOL)).glob("*-*"))  # no leftover of the failed image


def test_stopped_worker_is_not_proof_for_a_new_launcher(old_host):
    old_host.add_worker(POOL)
    old_host.publish("bad", launcher="#!/bin/bash\nexit 1\n")
    start_units(old_host)
    old_host.systemctl("stop", "wh-worker.service")
    assert run_script(old_host).returncode == 0
    script_ended(old_host)
    eventually(lambda: old_host.running(POOL) == "old", "pool worker")
    assert old_host.running(PERSONAL) is None
    assert_old_installation(old_host)
    old_host.systemctl("start", "wh-worker.service")
    eventually(lambda: old_host.running(PERSONAL) == "old", "start by the owner")


def test_stopped_worker_stays_stopped_until_its_owner_starts_it(old_host):
    start_units(old_host)
    old_host.systemctl("stop", "wh-worker.service")
    # The launcher exits with 143, which systemd counts as a failure.
    assert state_of(old_host, "wh-worker.service")["ActiveState"] == "failed"
    assert run_script(old_host).returncode == 0
    eventually(lambda: "is stopped" in status(old_host), "waiting")
    time.sleep(0.5)
    assert old_host.running() is None
    old_host.systemctl("start", "wh-worker.service")
    script_ended(old_host)
    assert old_host.running() == "new"


def test_crashed_worker_is_started_with_the_new_image(old_host):
    start_units(old_host)
    old_host.systemctl("stop", "wh-worker.service")
    path = old_host.fake / "unit-wh-worker.service"
    path.write_text(json.dumps({**json.loads(path.read_text()), "ExecMainStatus": 1, "Result": "start-limit-hit"}))
    assert run_script(old_host).returncode == 0
    script_ended(old_host)
    assert old_host.running() == "new"


def test_invisible_instance_is_not_idle(old_host):
    start_units(old_host)
    (old_host.fake / "hidden").touch()
    assert run_script(old_host).returncode == 0
    text = eventually(lambda: "shows no instance" in (s := status(old_host)) and s, "waiting")
    assert "--force" not in text
    time.sleep(0.5)
    assert old_host.running() == "old" and old_host.calls("apptainer", "stop") == []
    (old_host.fake / "hidden").unlink()
    script_ended(old_host)
    assert old_host.running() == "new"


def test_reinstalled_worker_is_left_alone(old_host):
    start_units(old_host)
    (old_host.fake / f"work-{PERSONAL}").write_text("jobs=1 sessions=0\njob pid=77 command=x")
    assert run_script(old_host).returncode == 0
    eventually(lambda: "pid=77" in status(old_host), "waiting")
    config = old_host.home / ".config/wh-worker/worker.json"
    config.write_text(json.dumps({**json.loads(config.read_text()), "worker_name": "wh-personal-2"}))
    assert "installed again" in script_ended(old_host)
    assert old_host.running() == "old" and old_host.calls("apptainer", "stop") == []


def test_first_update_waits_until_a_replaced_home_is_repaired(old_host):
    start_units(old_host)
    home = old_host.wh_dir() / "home"
    home.symlink_to(old_host.home)
    assert run_script(old_host, "--force").returncode == 0
    eventually(lambda: f"{home} is a link or a file" in status(old_host), "waiting")
    assert old_host.running() == "old" and old_host.calls("apptainer", "stop") == []
    home.unlink()
    script_ended(old_host)
    assert old_host.running() == "new"


def test_first_update_after_a_failed_one_with_undeletable_leftovers(old_host):
    undeletable(old_host.releases() / "status")
    start_units(old_host)
    assert run_script(old_host).returncode == 0
    script_ended(old_host)
    assert old_host.running() == "new"


@pytest.mark.parametrize("image", [{"launcher": "#!/bin/bash\nexit 1\n"}, {"reports": False}])
def test_stopping_the_update_service_undoes_the_trial(old_host, image):
    """Nobody else would end the restarts of a broken launcher."""
    old_host.publish("bad", **image)
    old_host.env["WH_UPDATE_POLL_SECONDS"] = "20"  # the script sleeps when the signal arrives
    start_units(old_host)
    assert run_script(old_host).returncode == 0
    drop_ins = Path(old_host.env["XDG_RUNTIME_DIR"])
    log = old_host.share / "images/releases/update.log"
    eventually(lambda: log.exists() and "restarted wh-worker.service" in log.read_text(), "trial")
    assert list(drop_ins.rglob("*.conf"))
    old_host.systemctl("stop", UPDATE_UNIT)
    assert not list(drop_ins.rglob("*.conf")) and not (old_host.releases() / "trial").exists()
    eventually(lambda: old_host.running() == "old", old_host.unit_log)
    assert "the update is interrupted" in status(old_host)
    assert_old_installation(old_host)
    # A second call ends it.
    old_host.env["WH_UPDATE_POLL_SECONDS"] = "0.1"
    assert run_script(old_host).returncode == 0
    script_ended(old_host)
    eventually(lambda: old_host.running() == "old", old_host.unit_log)


def test_update_from_the_web_ui_that_never_ended_blocks_only_for_30_minutes(host):
    host.systemctl("restart", "wh-worker.service")
    eventually(lambda: host.running() == "old", "first start")
    result = host.releases() / "result.json"
    result.write_text(json.dumps({"id": OTHER_ID, "status": "installing", "message": ""}))
    assert run_script(host).returncode == 0
    eventually(lambda: f"update {OTHER_ID}, requested in the web UI" in status(host), "waiting")
    before = time.time() - 31 * 60
    os.utime(result, (before, before))
    script_ended(host)
    assert host.running() == "new"


def test_first_update_with_a_failed_download_changes_nothing(old_host):
    (old_host.fake / "registry").unlink()
    start_units(old_host)
    assert run_script(old_host).returncode == 0
    assert "connection refused" in script_ended(old_host)
    assert "nothing was changed" in status(old_host)
    assert_old_installation(old_host)
    assert old_host.running() == "old" and old_host.calls("apptainer", "stop") == []
    # After a reboot the network can come up late.
    old_host.env["WH_UPDATE_RETRY_SECONDS"] = "1"
    assert run_script(old_host).returncode == 0
    eventually(lambda: "trying again" in status(old_host), "retry")
    old_host.publish("new")
    script_ended(old_host)
    assert old_host.running() == "new"


@pytest.mark.parametrize("mode", ["unit", "reboot"])
def test_interrupted_first_update_finishes_without_a_second_call(tmp_path, mode):
    """`unit`: SIGKILL of the script or of the launcher. `reboot`: everything ends."""
    def run(step: int) -> str | None:
        host = Host(tmp_path / f"{mode}-{step}", OLD_LAUNCHER)
        host.add_worker(PERSONAL)
        try:
            start_units(host)
            (host.fake / "kill-at").write_text(f"{step} {mode}")
            assert run_script(host).returncode == 0
            root = host.share / "images/releases"
            def interruption():
                return [call for call in host.calls() if call[1:2] == ["killed before"]]
            # The launcher deletes the release `installed` last, possibly after the script has ended.
            eventually(lambda: interruption() or not (
                (root / "update.id").exists() or (host.releases() / "installed").exists()
                or state_of(host, UPDATE_UNIT)["ActiveState"] != "inactive"), "end or interruption")
            killed = interruption()
            if mode == "reboot" and killed:
                eventually(lambda: (host.fake / "rebooting").exists(), "reboot")
                host.boot()
            log = script_ended(host)
            eventually(lambda: host.running() == "new", lambda: f"step {step} {killed}: {log}\n{host.unit_log()}")
            assert "# from new" in (host.share / "start-wh.sh").read_text()
            assert os.readlink(host.releases() / "current") != "installed"
            return "finished" if killed else None
        finally:
            host.close()

    assert len(interrupt_everywhere(run)) > 15


def test_first_update_that_is_always_interrupted_gives_up(old_host):
    old_host.publish("bad", reports=False)
    old_host.env["WH_UPDATE_HEALTH_SECONDS"] = "60"
    start_units(old_host)
    assert run_script(old_host).returncode == 0
    for _ in range(3):
        starts = len(old_host.calls("apptainer", "start", PERSONAL, "bad"))
        eventually(lambda: old_host.running() == "bad", lambda: old_host.unit_log())
        old_host.systemctl("restart", "wh-worker.service")
        eventually(lambda: old_host.running() == "old" or len(old_host.calls("apptainer", "start", PERSONAL, "bad")) > starts,
                   "next start")
    assert "interrupted 3 times" in script_ended(old_host)
    eventually(lambda: old_host.running() == "old", "old image")
    assert_old_installation(old_host)


def test_first_update_needs_an_installed_worker(tmp_path):
    host = Host(tmp_path, OLD_LAUNCHER)
    result = run_script(host)
    assert result.returncode == 1 and "no persistent worker" in result.stderr
    assert host.calls("systemctl") == []


def test_incomplete_download_of_the_script_does_nothing(old_host):
    script = UPDATE_SCRIPT.read_text()
    result = subprocess.run(["bash"], input=script[:script.rindex("main \"$@\"")], env=old_host.env,
                            capture_output=True, text=True, timeout=30)
    assert "running" not in result.stdout and old_host.calls("systemctl") == []


def test_minimal_path_uses_the_runtime_from_worker_json(old_host):
    hidden = old_host.fake / "opt/bin"
    hidden.mkdir(parents=True)
    (hidden / "singularity").symlink_to(FAKE_HOST)
    config = old_host.home / ".config/wh-worker/worker.json"
    config.write_text(json.dumps({**json.loads(config.read_text()), "runtime": str(hidden / "singularity")}))
    start_units(old_host)
    old_host.env["PATH"] = f"{old_host.fake / 'bin'}:/usr/bin:/bin"
    (old_host.fake / "bin/apptainer").rename(old_host.fake / "apptainer-of-the-old-launcher")
    assert run_script(old_host).returncode == 0
    log = script_ended(old_host)
    assert old_host.running() == "new", log
