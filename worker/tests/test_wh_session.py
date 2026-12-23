"""wh-session: runs and records one SSH session of a tailcat listener."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import random
import re
import signal
import subprocess
import termios
import time
from pathlib import Path

import pytest

from wh_test_helpers import WORKER_DIR, hermetic_env, write_executable

WRAPPER = WORKER_DIR / "wh-session.sh"
KEY = "nodekey:" + "a" * 64
LIMIT = 64 * 1024


class Sessions:
    """Runs the wrapper as tailcat does, with a harness directory of its own."""

    def __init__(self, tmp_path: Path, fake_bin: Path) -> None:
        self.records = tmp_path / "harness" / "sessions"
        self.records.parent.mkdir()
        _ = (self.records.parent / "worker-env.sh").write_text("export UV_CACHE_DIR='/local/a b'\n")
        self.env = hermetic_env(
            tmp_path, fake_bin, TAILCAT_PEER_KEY=KEY, CUDA_VISIBLE_DEVICES="0",
            XDG_CONFIG_HOME="/listener", TAILCAT_ADDR_FILE="/listener/address",
        )

    def popen(self, command: str | None, hide_gpus: str = "0", **kwargs) -> subprocess.Popen[bytes]:
        env = self.env if command is None else {**self.env, "SSH_ORIGINAL_COMMAND": command}
        streams = dict.fromkeys(("stdin", "stdout", "stderr"), subprocess.PIPE)
        return subprocess.Popen([WRAPPER, self.records, "dome", hide_gpus], env=env, **{**streams, **kwargs})

    def run(self, command: str | None, stdin: bytes = b"", hide_gpus: str = "0") -> tuple[int, bytes, bytes]:
        with self.popen(command, hide_gpus) as process:
            out, err = process.communicate(stdin, timeout=20)
        return process.returncode, out, err

    def record(self) -> dict[str, object]:
        [path] = self.records.glob("*.json")
        return json.loads(path.read_text())

    def saved(self, suffix: str) -> bytes:
        [path] = self.records.glob("*" + suffix)
        return path.read_bytes()


@pytest.fixture
def sessions(tmp_path: Path, fake_bin: Path) -> Sessions:
    return Sessions(tmp_path, fake_bin)


def test_command_is_recorded(sessions: Sessions) -> None:
    command = "echo \"it's\"; echo oops >&2; exit 7"
    assert sessions.run(command) == (7, b"it's\n", b"oops\n")
    record = sessions.record()
    assert record.pop("start") <= record.pop("end")
    assert record == {"user": "dome", "client_key": KEY, "kind": "command", "command": command, "exit_code": 7}
    assert sessions.saved(".out") == b"it's\n"
    assert sessions.saved(".err") == b"oops\n"
    files = list(sessions.records.iterdir())
    assert len(files) == 3
    assert {file.stat().st_mode & 0o777 for file in files} == {0o600}


def test_command_environment(sessions: Sessions) -> None:
    command = 'echo "$PWD|$UV_CACHE_DIR|$CUDA_VISIBLE_DEVICES|${XDG_CONFIG_HOME-unset}|${TAILCAT_ADDR_FILE-unset}|$(umask)"'
    umask = subprocess.check_output(["bash", "-c", "umask"], text=True).strip()
    _, out, _ = sessions.run(command)
    assert out.decode().strip() == f"{sessions.env['HOME']}|/local/a b|0|unset|unset|{umask}"


@pytest.mark.parametrize("command", [None, "echo \"[${CUDA_VISIBLE_DEVICES-unset}]\""])
def test_hide_gpus(sessions: Sessions, command: str | None) -> None:
    _, out, _ = sessions.run(command, stdin=b'echo "[${CUDA_VISIBLE_DEVICES-unset}]"\n', hide_gpus="1")
    assert out == b"[]\n"


@pytest.mark.parametrize(("hide_gpus", "expected"), [("0", b"1,3 PCI_BUS_ID\n"), ("1", b" PCI_BUS_ID\n")])
def test_lease_gpus(sessions: Sessions, hide_gpus: str, expected: bytes) -> None:
    _ = (sessions.records.parent / "session-env.sh").write_text(
        "export CUDA_VISIBLE_DEVICES=1,3\nexport CUDA_DEVICE_ORDER=PCI_BUS_ID\n")
    _, out, _ = sessions.run('echo "$CUDA_VISIBLE_DEVICES $CUDA_DEVICE_ORDER"', hide_gpus=hide_gpus)
    assert out == expected


def test_script_from_stdin(sessions: Sessions) -> None:
    assert sessions.run(None, stdin=b"echo out\necho err >&2\nexit 3\n") == (3, b"out\n", b"err\n")
    record = sessions.record()
    assert (record["kind"], record["command"], record["exit_code"]) == ("script", "", 3)


def run_on_terminal(sessions: Sessions, command: str | None, typed: bytes) -> tuple[int, bytes]:
    master, terminal = os.openpty()
    process = sessions.popen(command, stdin=terminal, stdout=terminal, stderr=terminal, start_new_session=True)
    os.close(terminal)
    _ = os.write(master, typed)
    output = b""
    while True:
        try:
            chunk = os.read(master, 4096)
        except OSError:  # EIO: every process of the session has closed the terminal
            break
        output += chunk
    os.close(master)
    return process.wait(timeout=20), output


def test_shell_on_a_terminal(sessions: Sessions) -> None:
    code, output = run_on_terminal(sessions, None, b"shopt -q login_shell && echo login-$((40 + 2))\nexit 5\n")
    assert code == 5
    assert b"login-42" in output
    record = sessions.record()
    assert (record["kind"], record["exit_code"]) == ("shell", 5)


def test_command_on_a_terminal_keeps_the_terminal(sessions: Sessions) -> None:
    code, output = run_on_terminal(sessions, "test -t 0 && test -t 1 && test -t 2 && echo yes", b"")
    assert (code, output) == (0, b"yes\r\n")
    assert sessions.record()["kind"] == "command"


def running(pid: int) -> bool:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()[0] != "Z"
    except (FileNotFoundError, ProcessLookupError):
        return False


@pytest.mark.parametrize(("command", "typed"), [
    ("echo pid=$$; exec sleep 60", b""),
    (None, b"bash -c 'echo pid=$$; exec sleep 60'\n"),
])
def test_hangup_ends_the_foreground_program(sessions: Sessions, command: str | None, typed: bytes) -> None:
    """tailcat's end closes the terminal, which must end what runs on it."""
    master, terminal = os.openpty()
    process = sessions.popen(
        command, stdin=terminal, stdout=terminal, stderr=terminal, start_new_session=True,
        preexec_fn=lambda: fcntl.ioctl(0, termios.TIOCSCTTY, 0),
    )
    os.close(terminal)
    _ = os.write(master, typed)
    output = b""
    while not (match := re.search(rb"pid=(\d+)\r\n", output)):
        output += os.read(master, 4096)
    pid = int(match[1])
    os.close(master)
    _ = process.wait(timeout=20)
    deadline = time.monotonic() + 5
    while running(pid) and time.monotonic() < deadline:
        time.sleep(0.01)
    survived = running(pid)
    if survived:
        os.kill(pid, signal.SIGKILL)
    assert not survived


@pytest.mark.parametrize("command", ["rsync --server -a . /x", "scp -t /x", "scp -f /x", "scp -r -p -t /x"])
def test_transfer_data_is_not_recorded(sessions: Sessions, fake_bin: Path, command: str) -> None:
    for name in ("rsync", "scp"):
        _ = write_executable(fake_bin / name, "#!/bin/sh\necho warning >&2\ncat\nexit 7\n")
    data = random.Random(1).randbytes(300_000)
    assert sessions.run(command, stdin=data) == (7, data, b"warning\n")
    record = sessions.record()
    assert (record["kind"], record["command"], record["exit_code"]) == ("transfer", command, 7)
    assert [file.suffix for file in sessions.records.iterdir()] == [".json"]


def test_binary_round_trip_keeps_the_first_64_kib(sessions: Sessions) -> None:
    data = random.Random(2).randbytes(3 * 1024 * 1024)
    code, out, err = sessions.run("tee /dev/stderr", stdin=data)
    digest = hashlib.sha256(data).digest()
    assert (code, hashlib.sha256(out).digest(), hashlib.sha256(err).digest()) == (0, digest, digest)
    assert sessions.saved(".out") == data[:LIMIT]
    assert sessions.saved(".err") == data[:LIMIT]


def test_output_is_not_delayed(sessions: Sessions) -> None:
    with sessions.popen('printf "name? "; read -r name; echo "hi $name"') as process:
        assert process.stdin and process.stdout
        assert process.stdout.read(6) == b"name? "
        out, _ = process.communicate(b"dome\n", timeout=20)
    assert out == b"hi dome\n"


def test_client_closes_early(sessions: Sessions) -> None:
    with sessions.popen("yes") as process:
        assert process.stdout
        assert process.stdout.read(4) == b"y\ny\n"
        process.stdout.close()
        assert process.wait(timeout=20) == 128 + 13
    assert sessions.record()["exit_code"] == 128 + 13


def test_background_process_does_not_hold_the_session(sessions: Sessions) -> None:
    with sessions.popen("sleep 60 >/dev/null 2>&1 </dev/null & echo $!") as process:
        out, _ = process.communicate(timeout=20)
    os.kill(int(out), 9)
    assert process.returncode == 0


def test_running_session_is_visible(sessions: Sessions) -> None:
    with sessions.popen("echo ready; read -r _") as process:
        assert process.stdout
        assert process.stdout.readline() == b"ready\n"
        record = sessions.record()
        assert (record["end"], record["exit_code"]) == (None, None)
        _ = process.communicate(b"\n", timeout=20)
    assert sessions.record()["exit_code"] == 0


@pytest.mark.parametrize("kind", ["not a directory", "no permission"])
def test_failed_record_does_not_change_the_session(sessions: Sessions, kind: str) -> None:
    if kind == "not a directory":
        _ = sessions.records.write_text("")
    else:
        sessions.records.mkdir(mode=0o500)
    data = random.Random(3).randbytes(200_000)
    assert sessions.run("cat; echo err >&2; exit 7", stdin=data) == (7, data, b"err\n")


def test_missing_worker_env(sessions: Sessions) -> None:
    (sessions.records.parent / "worker-env.sh").unlink()
    assert sessions.run("echo ok") == (0, b"ok\n", b"")
