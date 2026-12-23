#!/usr/bin/env python3
"""Start and stop one tailcat SSH listener. The orchestrator runs this on the worker.

    wh_listener.py start <dir> --allow KEY --derpmap-url URL --records DIR --user NAME --hide-gpus 0|1
    wh_listener.py stop <dir>

<dir> belongs to one listener. It holds the lock, the saved server key, the
server's log and address, and state.json, which names the running server. stop
deletes it, also when no server was running, so a later start has a new address.

Prints one JSON object: {"address": ...} or {"stopped": true|false} with exit
code 0, {"error": ...} with exit code 1.
"""

import argparse
import fcntl
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import List, NamedTuple, NoReturn, Optional

BOOT_ID_PATH = "/proc/sys/kernel/random/boot_id"
START_TIMEOUT_SECONDS = 20.0
STOP_TIMEOUT_SECONDS = 5.0
POLL_SECONDS = 0.05
RECORD_MAX_AGE_SECONDS = 30 * 24 * 3600
ERROR_LOG_LINES = 20
CLIENT_KEY = re.compile(r"nodekey:[0-9a-f]{64}")

LOCK = "lock"
STATE = "state.json"
ADDRESS = "address"
LOG = "log"


class ListenerError(Exception):
    pass


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise ListenerError(message)


def client_key(value: str) -> str:
    # tailcat admits every client when --allow is empty.
    if not CLIENT_KEY.fullmatch(value):
        raise argparse.ArgumentTypeError("expected nodekey:<64 hex digits>")
    return value


# ----------------------------------------------------------------------- processes


class ProcStat(NamedTuple):
    state: str
    start_ticks: int


def proc_stat(pid: int) -> Optional[ProcStat]:
    try:
        text = Path("/proc/{}/stat".format(pid)).read_text()
        # comm may contain spaces and ')'; fields start after the last ')'.
        fields = text[text.rfind(")") + 2:].split()
        return ProcStat(fields[0], int(fields[19]))
    except (OSError, ValueError, IndexError):
        return None


def current_boot_id() -> str:
    return Path(BOOT_ID_PATH).read_text().strip()


def server_alive(state: dict) -> bool:
    if state["boot_id"] != current_boot_id():
        return False
    stat = proc_stat(state["pid"])
    return stat is not None and stat.state != "Z" and stat.start_ticks == state["pid_start_ticks"]


def signal_and_wait(state: dict, signum: int) -> bool:
    """Whether the server is gone within STOP_TIMEOUT_SECONDS after the signal."""
    deadline = time.monotonic() + STOP_TIMEOUT_SECONDS
    if server_alive(state):
        try:
            os.kill(state["pid"], signum)
        except ProcessLookupError:
            return True
    while server_alive(state):
        if time.monotonic() >= deadline:
            return False
        time.sleep(POLL_SECONDS)
    return True


def stop_server(state: dict) -> None:
    if not signal_and_wait(state, signal.SIGTERM) and not signal_and_wait(state, signal.SIGKILL):
        raise ListenerError("tailcat process {} does not exit".format(state["pid"]))


# --------------------------------------------------------------------------- server


def read_state(directory: Path) -> Optional[dict]:
    """None if state.json is missing or damaged, for example by a host crash."""
    try:
        return json.loads((directory / STATE).read_text())
    except (FileNotFoundError, ValueError):
        return None


def find_servers(directory: Path) -> List[dict]:
    """The servers of this listener by their environment, for a lost state.json."""
    marker = b"TAILCAT_ADDR_FILE=" + os.fsencode(directory / ADDRESS)
    found = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        stat = proc_stat(int(entry))
        try:
            command = Path("/proc", entry, "cmdline").read_bytes().split(b"\0")
            # Sessions inherit the variable, so the command must match too.
            if command[:2] != [b"tailcat", b"serve"]:
                continue
            environment = Path("/proc", entry, "environ").read_bytes().split(b"\0")
        except OSError:
            continue  # exited, or another user's process
        if stat is not None and marker in environment:
            found.append({"pid": int(entry), "pid_start_ticks": stat.start_ticks, "boot_id": current_boot_id()})
    return found


def running_servers(directory: Path) -> List[dict]:
    state = read_state(directory)
    if state is None:
        return find_servers(directory)
    return [state] if server_alive(state) else []


def write_state(directory: Path, state: dict) -> None:
    temporary = directory / (STATE + ".tmp")
    temporary.write_text(json.dumps(state))
    os.replace(temporary, directory / STATE)


def lock(directory: Path, create: bool) -> None:
    """Held until this process exits. run_detached closes it for the server.

    Without `create`, a missing directory raises FileNotFoundError.
    """
    while True:
        if create:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            fd = os.open(directory / LOCK, os.O_RDWR | os.O_CREAT, 0o600)
        except FileNotFoundError:
            if create:
                continue  # a `stop` deleted the directory just now
            raise
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            if os.path.samestat(os.fstat(fd), os.stat(directory / LOCK)):
                return
        except FileNotFoundError:
            pass
        os.close(fd)  # a `stop` deleted this file while we waited for it


def detach_stdio(log: Path) -> None:
    os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
    log_fd = os.open(log, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_APPEND, 0o600)
    os.dup2(log_fd, 1)
    os.dup2(log_fd, 2)
    for entry in os.listdir("/proc/self/fd"):
        fd = int(entry)
        if fd > 2:
            try:
                os.close(fd)
            except OSError:
                pass


def run_detached(directory: Path, argv: list, env: dict) -> None:
    """Double fork + setsid so the caller (an SSH command) can return.

    The middle process writes state.json while the server is its child, so the
    pid cannot have been reused. The server waits for that on a pipe, and exits
    if the middle process dies first: no server runs without a state.json.
    """
    child = os.fork()
    if child:
        _, status = os.waitpid(child, 0)
        if status != 0:
            raise ListenerError("cannot start tailcat or write {}".format(directory / STATE))
        return
    code = 1
    try:
        os.setsid()
        state_written, report_state = os.pipe()
        server = os.fork()
        if server == 0:
            os.close(report_state)
            if not os.read(state_written, 1):
                return  # the finally clause exits
            detach_stdio(directory / LOG)
            os.chdir("/")
            signal.signal(signal.SIGPIPE, signal.SIG_DFL)  # Python ignores it, exec would keep that
            try:
                os.execvpe(argv[0], argv, env)
            except OSError as error:
                os.write(2, "cannot run {}: {}\n".format(argv[0], error).encode())
        else:
            write_state(directory, {
                "pid": server,
                "pid_start_ticks": proc_stat(server).start_ticks,
                "boot_id": current_boot_id(),
                "argv": argv,
            })
            os.write(report_state, b"1")
            code = 0
    finally:
        os._exit(code)


def create_server_key(directory: Path, env: dict) -> None:
    """The key makes the address stable. genkey works offline: without --region
    the relay region is chosen from the DERP map at each server start."""
    key = directory / "tailcat" / "keys" / "listener.private.json"
    try:
        json.loads(key.read_text())
        return
    except FileNotFoundError:
        pass
    except ValueError:
        key.unlink()  # left by a genkey that failed or was killed; genkey never overwrites
    result = subprocess.run(
        ["tailcat", "genkey", "--key=listener"], env=env, stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=START_TIMEOUT_SECONDS,
    )
    if result.returncode != 0:
        raise ListenerError("tailcat genkey failed: " + result.stderr.decode(errors="replace").strip())


def log_tail(directory: Path) -> str:
    try:
        text = (directory / LOG).read_text(errors="replace")
    except FileNotFoundError:
        return ""
    return "\n".join(text.splitlines()[-ERROR_LOG_LINES:])


def wait_for_address(directory: Path) -> str:
    state = read_state(directory)
    deadline = time.monotonic() + START_TIMEOUT_SECONDS
    while server_alive(state):
        try:
            address = (directory / ADDRESS).read_text().strip()
        except FileNotFoundError:
            address = ""
        if address:
            return address
        if time.monotonic() >= deadline:
            stop_server(state)
            raise ListenerError(
                log_tail(directory) or "tailcat gave no address within {:.0f} s".format(START_TIMEOUT_SECONDS))
        time.sleep(POLL_SECONDS)
    raise ListenerError(log_tail(directory) or "tailcat exited without a message")


def delete_old_records(records: Path) -> None:
    oldest = time.time() - RECORD_MAX_AGE_SECONDS
    try:
        entries = list(os.scandir(records))
    except OSError:
        return
    for entry in entries:
        try:
            if entry.is_file(follow_symlinks=False) and entry.stat(follow_symlinks=False).st_mtime < oldest:
                os.unlink(entry.path)
        except OSError:
            pass  # another listener deleted it, or it is not ours to delete


# ------------------------------------------------------------------------- commands


def command_start(args: argparse.Namespace) -> dict:
    directory = Path(os.path.abspath(args.dir))
    records = Path(os.path.abspath(args.records))
    argv = [
        "tailcat", "serve", "--key=listener", "--allow=" + args.allow, "--derpmap-url=" + args.derpmap_url,
        "no-auth-ssh,all", "--", "wh-session", str(records), args.user, args.hide_gpus,
    ]
    lock(directory, create=True)
    delete_old_records(records)
    running = running_servers(directory)
    if not running or running[0].get("argv") != argv:
        for server in running:
            stop_server(server)
        (directory / ADDRESS).unlink(missing_ok=True)
        env = dict(os.environ, XDG_CONFIG_HOME=str(directory), TAILCAT_ADDR_FILE=str(directory / ADDRESS))
        create_server_key(directory, env)
        run_detached(directory, argv, env)
    return {"address": wait_for_address(directory)}


def command_stop(args: argparse.Namespace) -> dict:
    directory = Path(os.path.abspath(args.dir))
    try:
        lock(directory, create=False)
    except FileNotFoundError:
        return {"stopped": False}
    running = running_servers(directory)
    for server in running:
        stop_server(server)
    shutil.rmtree(directory)
    return {"stopped": bool(running)}


def parse_args() -> argparse.Namespace:
    parser = Parser(description="Start and stop one tailcat SSH listener.")
    commands = parser.add_subparsers(required=True, metavar="start|stop")
    start = commands.add_parser("start")
    start.add_argument("dir")
    start.add_argument("--allow", required=True, type=client_key)
    start.add_argument("--derpmap-url", required=True)
    start.add_argument("--records", required=True)
    start.add_argument("--user", required=True)
    start.add_argument("--hide-gpus", required=True, choices=("0", "1"))
    start.set_defaults(run=command_start)
    stop = commands.add_parser("stop")
    stop.add_argument("dir")
    stop.set_defaults(run=command_stop)
    return parser.parse_args()


def main() -> int:
    try:
        args = parse_args()
        result, code = args.run(args), 0
    except (ListenerError, OSError, ValueError, subprocess.SubprocessError) as error:
        result, code = {"error": str(error)}, 1
    print(json.dumps(result))
    return code


if __name__ == "__main__":
    sys.exit(main())
