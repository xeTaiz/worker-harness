"""wh_listener.py: starts, reuses and stops one tailcat listener."""

from __future__ import annotations

import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from wh_test_helpers import RECORD_ARGV, WORKER_DIR, hermetic_env, read_calls, write_executable

HELPER = WORKER_DIR / "wh_listener.py"
KEY = "nodekey:" + "a" * 64
OTHER_KEY = "nodekey:" + "b" * 64
URL = "https://wh.example/api/v1/derpmap.json"
DAY = 24 * 3600

# The address is the saved key, so it is stable exactly if the key is reused.
# Like the real one, a failed genkey leaves an empty file and genkey does not
# overwrite. The server ends as a process named `tailcat serve`.
FAKE_TAILCAT = "#!/bin/bash\n" + RECORD_ARGV + r"""
key="$XDG_CONFIG_HOME/tailcat/keys/listener.private.json"
if [ "$1" = genkey ]; then
  mkdir -p "$(dirname "$key")"
  [ ! -e "$key" ] || { echo "key exists" >&2; exit 1; }
  : >"$key"
  [ -z "$FAKE_GENKEY_ERROR" ] || { echo "$FAKE_GENKEY_ERROR" >&2; exit 1; }
  echo "\"tc-$RANDOM$RANDOM\"" >"$key"
  exit
fi
[ -z "$FAKE_SERVE_ERROR" ] || { echo "$FAKE_SERVE_ERROR" >&2; exit 1; }
[ -n "$FAKE_SILENT" ] || cat "$key" >"$TAILCAT_ADDR_FILE"
[ -z "$FAKE_IGNORES_TERM" ] || trap '' TERM
exec -a tailcat tail serve -q -f /dev/null 2>/dev/null
"""


class Listener:
    def __init__(self, tmp_path: Path, fake_bin: Path) -> None:
        _ = write_executable(fake_bin / "tailcat", FAKE_TAILCAT)
        self.env = hermetic_env(tmp_path, fake_bin)
        self.dir = tmp_path / "ssh" / "listener1"
        self.records = tmp_path / "sessions"

    def popen(self, *args: str, patch: str = "", **env: str) -> subprocess.Popen[str]:
        """`patch` is Python run before main(), to shorten a timeout or inject a failure."""
        code = f"import os, sys, wh_listener\n{patch}\nsys.exit(wh_listener.main())"
        return subprocess.Popen(
            [sys.executable, "-B", "-c", code, *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env={**self.env, "PYTHONPATH": str(HELPER.parent), **env},
        )

    def helper(self, *args: str, **kwargs: str) -> tuple[int, dict[str, object]]:
        with self.popen(*args, **kwargs) as process:
            out, err = process.communicate(timeout=25)
        assert err == ""
        return process.returncode, json.loads(out)

    def start_args(self, allow: str = KEY, hide_gpus: str = "1") -> list[str]:
        return [
            "start", str(self.dir), "--allow", allow, "--derpmap-url", URL, "--records", str(self.records),
            "--user", "dome", "--hide-gpus", hide_gpus,
        ]

    def start(self, allow: str = KEY, **kwargs: str) -> tuple[int, dict[str, object]]:
        return self.helper(*self.start_args(allow), **kwargs)

    def stop(self, **kwargs: str) -> tuple[int, dict[str, object]]:
        return self.helper("stop", str(self.dir), **kwargs)

    def state(self) -> dict[str, object]:
        return json.loads((self.dir / "state.json").read_text())

    def pid(self) -> int:
        pid = self.state()["pid"]
        assert isinstance(pid, int)
        return pid

    def crash(self) -> None:
        """The server dies without `stop`, so its directory stays."""
        pid = self.pid()
        os.kill(pid, signal.SIGKILL)
        while alive(pid):
            time.sleep(0.01)

    def calls(self, subcommand: str) -> list[list[str]]:
        return [call for call in read_calls(Path(self.env["FAKE_LOG"])) if call[1] == subcommand]


def wait_for_exec(pid: int) -> None:
    """The fake becomes `tailcat serve` only after it wrote the address."""
    while not Path(f"/proc/{pid}/cmdline").read_bytes().startswith(b"tailcat\0serve\0"):
        time.sleep(0.01)


def alive(pid: int) -> bool:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0] != "Z"
    except FileNotFoundError:
        return False


@pytest.fixture
def listener(tmp_path: Path, fake_bin: Path) -> Iterator[Listener]:
    listener = Listener(tmp_path, fake_bin)
    yield listener
    _ = listener.stop()


def test_start_runs_a_detached_server(listener: Listener) -> None:
    code, reply = listener.start()
    assert code == 0
    key_file = listener.dir / "tailcat" / "keys" / "listener.private.json"
    assert reply == {"address": key_file.read_text().strip()}
    assert listener.calls("serve") == [[
        "tailcat", "serve", "--key=listener", f"--allow={KEY}", f"--derpmap-url={URL}", "no-auth-ssh,all",
        "--", "wh-session", str(listener.records), "dome", "1",
    ]]
    pid = listener.pid()
    assert alive(pid)
    assert os.getsid(pid) not in (pid, os.getsid(0))  # own session, and no session leader
    assert listener.dir.stat().st_mode & 0o777 == 0o700


def test_server_does_not_hold_the_lock(listener: Listener) -> None:
    assert listener.start()[0] == 0
    with (listener.dir / "lock").open() as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_same_arguments_reuse_the_server(listener: Listener) -> None:
    first = listener.start()
    pid = listener.pid()
    assert listener.start() == first
    assert listener.pid() == pid
    assert len(listener.calls("serve")) == 1


def test_changed_arguments_restart_with_the_same_address(listener: Listener) -> None:
    first = listener.start()
    pid = listener.pid()
    assert listener.start(allow=OTHER_KEY) == first
    assert not alive(pid)
    assert alive(listener.pid())
    assert f"--allow={OTHER_KEY}" in listener.calls("serve")[-1]
    assert len(listener.calls("genkey")) == 1


@pytest.mark.parametrize("change", [{"pid_start_ticks": 1}, {"boot_id": "another boot"}])
def test_reused_pid_is_not_the_server(listener: Listener, change: dict[str, object]) -> None:
    """state.json from before a restart names a PID that now belongs to another process."""
    first = listener.start()
    listener.crash()
    with subprocess.Popen(["sleep", "60"]) as stranger:
        ticks = int(Path(f"/proc/{stranger.pid}/stat").read_text().rpartition(")")[2].split()[19])
        stale = json.dumps({**listener.state(), "pid": stranger.pid, "pid_start_ticks": ticks, **change})
        _ = (listener.dir / "state.json").write_text(stale)
        assert listener.start() == first
        assert listener.pid() != stranger.pid
        listener.crash()
        _ = (listener.dir / "state.json").write_text(stale)
        assert listener.stop() == (0, {"stopped": False})
        assert stranger.poll() is None
        stranger.kill()


def test_failed_server_returns_its_log_not_the_old_address(listener: Listener) -> None:
    assert listener.start()[0] == 0
    listener.crash()
    assert listener.start(FAKE_SERVE_ERROR="fetching DERPMap: refused") == (1, {"error": "fetching DERPMap: refused"})


def test_failed_genkey_does_not_block_later_starts(listener: Listener) -> None:
    failed = (1, {"error": "tailcat genkey failed: disk full"})
    assert listener.start(FAKE_GENKEY_ERROR="disk full") == failed
    assert listener.start(FAKE_GENKEY_ERROR="disk full") == failed
    assert listener.start()[0] == 0


def test_truncated_key_is_replaced(listener: Listener) -> None:
    key_file = listener.dir / "tailcat" / "keys" / "listener.private.json"
    key_file.parent.mkdir(parents=True)
    _ = key_file.write_text('{"Private')
    code, reply = listener.start()
    assert (code, reply) == (0, {"address": key_file.read_text().strip()})


@pytest.mark.parametrize("damage", ["", "\0\0\0", None])
def test_damaged_state_does_not_hide_the_server(listener: Listener, damage: str | None) -> None:
    def damage_state() -> int:
        pid = listener.pid()
        wait_for_exec(pid)
        path = listener.dir / "state.json"
        if damage is None:
            path.unlink()
        else:
            _ = path.write_text(damage)
        return pid

    # The server of another listener must stay.
    other = Listener.__new__(Listener)
    other.env, other.records, other.dir = listener.env, listener.records, listener.dir.with_name("listener2")
    assert other.start()[0] == 0
    wait_for_exec(other.pid())

    first = listener.start()
    pid = damage_state()
    assert listener.start() == first
    assert not alive(pid)
    pid = damage_state()
    assert listener.stop() == (0, {"stopped": True})
    assert not alive(pid)
    assert not listener.dir.exists()
    assert alive(other.pid())
    assert other.stop() == (0, {"stopped": True})


def test_no_server_runs_without_state(listener: Listener) -> None:
    """The middle process is killed after the fork, before it wrote state.json."""
    code, _ = listener.start(patch="wh_listener.write_state = lambda *args: os.kill(os.getpid(), 9)")
    assert code == 1
    time.sleep(0.5)  # an unknown server would start in this time
    assert listener.calls("serve") == []


def test_start_waiting_for_a_deleted_lock(listener: Listener) -> None:
    """`stop` deletes the directory while a `start` waits for its lock."""
    listener.dir.mkdir(parents=True)
    path = listener.dir / "lock"
    with path.open("w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        process = listener.popen(*listener.start_args())
        while str(path) not in [os.path.realpath(fd) for fd in Path(f"/proc/{process.pid}/fd").iterdir()]:
            time.sleep(0.01)
        shutil.rmtree(listener.dir)
        # The next owner of the new lock, which the waiting `start` must respect.
        listener.dir.mkdir()
        with path.open("w") as new:
            fcntl.flock(new, fcntl.LOCK_EX)
            fcntl.flock(held, fcntl.LOCK_UN)
            with pytest.raises(subprocess.TimeoutExpired):
                _ = process.wait(timeout=0.5)
            assert listener.calls("genkey") == []
    out, err = process.communicate(timeout=25)
    assert (process.returncode, err) == (0, "")
    assert json.loads(out)["address"]


def test_missing_tailcat(listener: Listener, fake_bin: Path) -> None:
    assert listener.start()[0] == 0
    listener.crash()
    code, reply = listener.start(PATH=str(fake_bin / "none"))
    assert code == 1
    assert "cannot run tailcat" in str(reply["error"])


def test_server_without_address_is_stopped(listener: Listener) -> None:
    code, reply = listener.start(FAKE_SILENT="1", patch="wh_listener.START_TIMEOUT_SECONDS = 0.5")
    assert code == 1
    assert "no address" in str(reply["error"])
    assert not alive(listener.pid())


@pytest.mark.parametrize("allow", ["", "none", f"{KEY},{OTHER_KEY}"])
def test_only_one_client_key_is_accepted(listener: Listener, allow: str) -> None:
    code, reply = listener.start(allow=allow)
    assert code == 1
    assert "nodekey" in str(reply["error"])
    assert listener.calls("serve") == []


def test_stop_deletes_the_directory(listener: Listener) -> None:
    assert listener.start()[0] == 0
    pid = listener.pid()
    assert listener.stop() == (0, {"stopped": True})
    assert not alive(pid)
    assert not listener.dir.exists()
    assert listener.stop() == (0, {"stopped": False})
    assert not listener.dir.exists()


def test_stop_deletes_the_directory_of_a_dead_server(listener: Listener) -> None:
    assert listener.start()[0] == 0
    listener.crash()
    assert listener.stop() == (0, {"stopped": False})
    assert not listener.dir.exists()


def test_failed_deletion_can_be_retried(listener: Listener) -> None:
    assert listener.start()[0] == 0
    listener.dir.parent.chmod(0o500)
    code, reply = listener.stop()
    listener.dir.parent.chmod(0o700)
    assert (code, list(reply)) == (1, ["error"])
    assert listener.stop() == (0, {"stopped": False})
    assert not listener.dir.exists()


def test_stop_keeps_the_directory_of_a_server_that_does_not_exit(listener: Listener) -> None:
    assert listener.start()[0] == 0
    code, reply = listener.stop(patch="wh_listener.signal_and_wait = lambda state, signum: False")
    assert code == 1
    assert "does not exit" in str(reply["error"])
    assert alive(listener.pid())


def test_stop_kills_a_server_that_ignores_term(listener: Listener) -> None:
    assert listener.start(FAKE_IGNORES_TERM="1")[0] == 0
    pid = listener.pid()
    wait_for_exec(pid)  # the fake sets its trap after it wrote the address
    assert listener.stop(patch="wh_listener.STOP_TIMEOUT_SECONDS = 0.3") == (0, {"stopped": True})
    assert not alive(pid)


def test_start_deletes_records_older_than_30_days(listener: Listener) -> None:
    listener.records.mkdir()
    for name, age in (("old.json", 31), ("old.out", 31), ("new.json", 29)):
        path = listener.records / name
        path.touch()
        os.utime(path, (time.time() - age * DAY,) * 2)
    assert listener.start()[0] == 0
    assert [path.name for path in listener.records.iterdir()] == ["new.json"]
