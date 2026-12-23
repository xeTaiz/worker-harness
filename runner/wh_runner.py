#!/usr/bin/env python3
"""Worker Harness job supervisor (CONTRACTS.md section 6).

Stdlib only, Python >= 3.9, Linux. Every command prints exactly one JSON object.

  launch <jobdir>                         detach a subreaper supervisor that runs script.sh
  probe <jobdir>                          report absent|starting|running|finished|lost|launch_failed
  stop <jobdir> --reason R --grace S      sticky: TERM the whole tree, KILL after S seconds
  signal <jobdir> --name checkpoint       USR1 to the job's process group

Only result.json with descendants_exited: true proves completion. The
supervisor is a child subreaper, so every descendant (including ones that
called setsid) is reparented to it and the result is written only once it has
no children left. A crashed supervisor leaves no result: the job is "lost", also
when it (or the launch command) died before writing runtime.json.

Stop requests are the durable file stop.json (first writer wins), polled by the
supervisor; checkpoints are SIGUSR1 to the supervisor, which forwards them to
the job's process group while that group still exists in its tree.
"""

from __future__ import annotations

import argparse
import ctypes
import errno
import glob
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, NamedTuple, NoReturn, Optional, Set, Tuple

RUNNER_VERSION = "1"

SCRIPT = "script.sh"
ENV = "env.json"
SANDBOX = "sandbox.json"
LAUNCH = "launch.json"
RUNTIME = "runtime.json"
OUTPUT = "output.log"
RESULT = "result.json"
LAUNCH_ERROR = "launch_error.json"
STOP = "stop.json"

BOOT_ID_PATH = "/proc/sys/kernel/random/boot_id"
PR_SET_CHILD_SUBREAPER = 36
POLL_SECONDS = 0.05
LAUNCH_TIMEOUT_SECONDS = 30.0
STOP_WAIT_SLACK_SECONDS = 15.0
EXTERNAL_STOP_GRACE_SECONDS = 10.0
EXTERNAL_STOP_REASON = "supervisor_terminated"


class CommandError(Exception):
    """The command itself failed; reported as {"error": ...} with exit 1."""


# --------------------------------------------------------------------------- files


def _fsync_directory(directory: Path) -> None:
    fd = os.open(str(directory), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_temporary(path: Path, value: dict) -> Path:
    temporary = path.with_name(".{}.{}.tmp".format(path.name, os.getpid()))
    fd = os.open(str(temporary), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(value, stream)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    return temporary


def write_json_atomic(path: Path, value: dict) -> None:
    temporary = _write_temporary(path, value)
    try:
        os.replace(str(temporary), str(path))
    finally:
        if temporary.exists():
            temporary.unlink()
    _fsync_directory(path.parent)


def create_json_exclusive(path: Path, value: dict) -> bool:
    """Atomically create path with value; False if it already exists."""
    temporary = _write_temporary(path, value)
    try:
        os.link(str(temporary), str(path))
    except FileExistsError:
        return False
    finally:
        temporary.unlink()
    _fsync_directory(path.parent)
    return True


def read_json(path: Path) -> Optional[dict]:
    try:
        text = path.read_text()
    except FileNotFoundError:
        return None
    try:
        value = json.loads(text)
    except ValueError as error:
        raise CommandError("{} is not valid JSON: {}".format(path, error))
    if not isinstance(value, dict):
        raise CommandError("{} must contain a JSON object".format(path))
    return value


def read_result(jobdir: Path) -> Optional[dict]:
    result = read_json(jobdir / RESULT)
    if result is None or result.get("descendants_exited") is not True:
        return None
    return result


def current_boot_id() -> str:
    return Path(BOOT_ID_PATH).read_text().strip()


# ----------------------------------------------------------------------- processes


class ProcStat(NamedTuple):
    state: str
    ppid: int
    pgid: int
    start_ticks: int


def proc_stat(pid: int) -> Optional[ProcStat]:
    try:
        text = Path("/proc/{}/stat".format(pid)).read_text()
        # comm may contain spaces and ')'; fields start after the last ')'.
        fields = text[text.rfind(")") + 2:].split()
        return ProcStat(fields[0], int(fields[1]), int(fields[2]), int(fields[19]))
    except (OSError, ValueError, IndexError):
        return None


def descendants(ancestor: int) -> Dict[int, ProcStat]:
    """Every live process below ancestor, keyed by pid."""
    stats = {}
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            stat = proc_stat(int(entry))
            if stat is not None:
                stats[int(entry)] = stat
    children: Dict[int, List[int]] = {}
    for pid, stat in stats.items():
        children.setdefault(stat.ppid, []).append(pid)
    found = {}
    pending = list(children.get(ancestor, ()))
    while pending:
        pid = pending.pop()
        if pid not in found:
            found[pid] = stats[pid]
            pending.extend(children.get(pid, ()))
    return found


_pidfd_supported = hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal")


def _open_pidfd(pid: int) -> Optional[int]:
    """A pidfd for pid, or None when the kernel/Python lacks pidfd support."""
    global _pidfd_supported
    if not _pidfd_supported:
        return None
    try:
        return os.pidfd_open(pid)
    except OSError as error:
        if error.errno in (errno.ENOSYS, errno.EPERM):
            _pidfd_supported = False
            return None
        raise


def send_signal(pid: int, start_ticks: int, signum: int) -> bool:
    """Signal pid only if it is still the process that started at start_ticks.

    With a pidfd the identity check and the signal refer to the same process;
    without one, a PID reused between check and kill is a narrow residual race.
    """
    try:
        pidfd = _open_pidfd(pid)
    except ProcessLookupError:
        return False
    try:
        stat = proc_stat(pid)
        if stat is None or stat.start_ticks != start_ticks:
            return False
        if pidfd is None:
            os.kill(pid, signum)
        else:
            signal.pidfd_send_signal(pidfd, signum)
        return True
    except ProcessLookupError:
        return False
    finally:
        if pidfd is not None:
            os.close(pidfd)


def become_subreaper() -> None:
    if not sys.platform.startswith("linux"):
        raise RuntimeError("the job supervisor requires Linux")
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        code = ctypes.get_errno()
        raise OSError(code, "prctl(PR_SET_CHILD_SUBREAPER): " + os.strerror(code))


# ----------------------------------------------------------------------- inspection


def supervisor_alive(runtime: dict) -> bool:
    if runtime.get("boot_id") != current_boot_id():
        return False
    stat = proc_stat(runtime["pid"])
    return stat is not None and stat.state != "Z" and stat.start_ticks == runtime["pid_start_ticks"]


def _launch_process_exists(jobdir: Path) -> bool:
    """One pass over /proc for a live ``launch`` process of this job."""
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            try:
                argv = Path("/proc/{}/cmdline".format(entry)).read_bytes().split(b"\0")
            except OSError:  # exited, or another user's process under hidepid
                continue
            if b"launch" in argv and any(
                    os.path.basename(argument) == os.fsencode(jobdir.name) for argument in argv):
                return True
    return False

def launch_alive(jobdir: Path) -> bool:
    """Whether a process that can still start the job exists.

    The launch command, its intermediate child and the supervisor are forks without
    exec, so all of them (also those of older runner versions) keep the command line
    ``... launch <jobdir>``; a zombie has none. A pass can only miss them when one forks
    during the pass. There are two forks, so a third empty pass proves that none is left,
    and launch.json keeps any later launch from starting the job.
    """
    return any(_launch_process_exists(jobdir) for _ in range(3))

def inspect(jobdir: Path) -> dict:
    if not jobdir.is_dir():
        return {"state": "absent"}
    runtime = read_json(jobdir / RUNTIME)
    result = read_result(jobdir)
    if result is None:
        launch_error = read_json(jobdir / LAUNCH_ERROR)
        if launch_error is not None:
            return {"state": "launch_failed", "launch_error": launch_error}
        if runtime is not None:
            if supervisor_alive(runtime):
                return {"state": "running", "runtime": runtime}
            # The supervisor may have written its result and exited meanwhile.
            result = read_result(jobdir)
            if result is None:
                return {"state": "lost", "runtime": runtime}
        elif (jobdir / LAUNCH).exists():
            if launch_alive(jobdir):
                return {"state": "starting"}
            # Whatever the supervisor wrote before it exited is final now.
            if ((jobdir / RUNTIME).exists() or (jobdir / LAUNCH_ERROR).exists()
                    or read_result(jobdir) is not None):
                return inspect(jobdir)
            return {"state": "lost"}
        else:
            return {"state": "absent"}
    view = {"state": "finished", "result": result}
    if runtime is not None:
        view["runtime"] = runtime
    return view


# ----------------------------------------------------------------------- supervisor


# Written by the worker entrypoint at <harness_dir>/worker-env.json: settings every
# job needs but a Tailscale SSH session does not inherit (e.g. the NVIDIA driver
# libraries Apptainer binds under --nv). Job env.json entries override it.
WORKER_ENV = "worker-env.json"


def _string_map(path: Path, required: bool) -> Dict[str, str]:
    values = read_json(path)
    if values is None:
        if required:
            raise RuntimeError("missing {}".format(path))
        return {}
    for key, value in values.items():
        if not isinstance(value, str) or not key or "=" in key:
            raise RuntimeError("{} entry {!r} must map a name to a string".format(path.name, key))
    return values


def load_environment(jobdir: Path) -> Dict[str, str]:
    environment = dict(os.environ)
    environment.update(_string_map(jobdir.parent.parent / WORKER_ENV, required=False))
    environment.update(_string_map(jobdir / ENV, required=True))
    return environment


def stop_request(jobdir: Path) -> Optional[Tuple[str, float]]:
    request = read_json(jobdir / STOP)
    if request is None:
        return None
    grace = request.get("grace")
    if isinstance(grace, bool) or not isinstance(grace, (int, float)) or not grace >= 0:
        grace = EXTERNAL_STOP_GRACE_SECONDS
    return str(request.get("reason")), float(grace)


def load_sandbox(jobdir: Path) -> Optional[dict]:
    spec = read_json(jobdir / SANDBOX)
    if spec is None:
        return None
    storages = spec.get("storages", [])
    if not isinstance(storages, list) or any(not isinstance(p, str) or not os.path.isabs(p) for p in storages):
        raise RuntimeError("sandbox.json storages must be a list of absolute paths")
    return spec


OOM_WAIT_TIMEOUT_SECONDS = 15.0
OOM_WAIT_POLL_SECONDS = 0.2


def read_pool_host_oom(pool_host_file: Optional[str]) -> Optional[Tuple[int, Optional[float]]]:
    """Return ``(oom_kill_count, updated_at)`` from ``pool-host.json`` or None."""
    if not pool_host_file:
        return None
    try:
        data = json.loads(Path(pool_host_file).read_text())
        value = data.get("oom_kill_count")
        if isinstance(value, int) and not isinstance(value, bool):
            updated = data.get("updated_at")
            ts = float(updated) if isinstance(updated, (int, float)) and not isinstance(updated, bool) else None
            return value, ts
    except (OSError, ValueError, TypeError):
        pass
    return None


def wait_for_oom_sample(
    pool_host_file: Optional[str],
    *,
    after_time: float,
    baseline: Optional[int] = None,
    timeout: float = OOM_WAIT_TIMEOUT_SECONDS,
) -> Optional[int]:
    """Wait (bounded) for ``pool-host.json`` to have ``updated_at >= after_time`` (or already
    show an incremented count) so watcher cadence (~5 s) does not cause missed OOMs."""
    if not pool_host_file:
        return None
    deadline = time.monotonic() + timeout
    latest: Optional[int] = None
    while True:
        sample = read_pool_host_oom(pool_host_file)
        if sample is not None:
            count, updated_at = sample
            latest = count
            if baseline is not None and count > baseline:
                return count
            if updated_at is None or updated_at >= after_time:
                return count
        if time.monotonic() >= deadline:
            return latest
        time.sleep(OOM_WAIT_POLL_SECONDS)


def build_bwrap_argv(jobdir: Path, script: Path, sandbox: dict, env: Dict[str, str]) -> List[str]:
    argv = [
        "bwrap",
        "--unshare-ipc",
        "--unshare-pid",
        "--die-with-parent",
    ]
    if sandbox.get("network", False) is False:
        argv.append("--unshare-net")
    argv.extend([
        "--ro-bind", "/", "/",
        "--dev", "/dev",
        "--proc", "/proc",
        "--tmpfs", "/tmp",
        "--tmpfs", "/var/tmp",
    ])
    for hidden_dir in ("/var/lib/wh", "/data", "/local"):
        if os.path.isdir(hidden_dir):
            argv.extend(["--tmpfs", hidden_dir])
    for extra_mask in sandbox.get("mask_dirs", ()):
        if isinstance(extra_mask, str) and os.path.isabs(extra_mask) and os.path.isdir(extra_mask):
            argv.extend(["--tmpfs", extra_mask])
    home = env.get("HOME")
    if home and os.path.isabs(home) and home != "/" and os.path.isdir(home):
        argv.extend(["--tmpfs", home])
    # Mount the job directory read-write (on top of the /var/lib/wh tmpfs if under it).
    jobdir_str = str(jobdir)
    argv.extend(["--bind", jobdir_str, jobdir_str])
    # Bind NVIDIA devices when present on the host/container.
    for dev in sorted(glob.glob("/dev/nvidia*")):
        argv.extend(["--dev-bind", dev, dev])
    for storage_path in sandbox.get("storages", []):
        argv.extend(["--bind", storage_path, storage_path])
    argv.extend(["--", "/bin/bash", str(script)])
    return argv


def _set_oom_score_adj(score: int) -> None:
    try:
        Path("/proc/self/oom_score_adj").write_text(str(score))
    except OSError:
        pass


def write_result(
    jobdir: Path,
    boot_id: str,
    status: Optional[int],
    stop_reason: Optional[str],
    *,
    oom: bool = False,
) -> None:
    exit_code = None
    signal_name = None
    if status is not None and os.WIFEXITED(status):
        exit_code = os.WEXITSTATUS(status)
    elif status is not None and os.WIFSIGNALED(status):
        number = os.WTERMSIG(status)
        try:
            signal_name = signal.Signals(number).name
        except ValueError:
            signal_name = "SIG{}".format(number)
    write_json_atomic(jobdir / RESULT, {
        "exit_code": exit_code,
        "signal": signal_name,
        "finished_at": time.time(),
        "boot_id": boot_id,
        "descendants_exited": True,
        "stop_reason": stop_reason,
        "oom": oom,
    })


class Supervisor:
    """Runs script.sh as a session leader and reaps its whole tree."""

    def __init__(self, jobdir: Path) -> None:
        self.jobdir = jobdir
        self.boot_id = current_boot_id()
        self.pid = os.getpid()
        self.root: Optional["subprocess.Popen[bytes]"] = None
        self.root_pid = 0
        self.root_status: Optional[int] = None
        self.stop: Optional[Tuple[str, float, float]] = None  # reason, grace, since
        self.terminated: Set[Tuple[int, int]] = set()
        self.external_stop = False
        self.checkpoint_pending = False
        self.sandboxed = False
        self.pool_host_file: Optional[str] = None
        self.oom_kills_before: Optional[int] = None

    def _on_terminate(self, signum, frame) -> None:
        self.external_stop = True

    def _on_checkpoint(self, signum, frame) -> None:
        self.checkpoint_pending = True

    def run(self) -> None:
        pending_stop = stop_request(self.jobdir)
        if pending_stop is not None:
            write_result(self.jobdir, self.boot_id, None, pending_stop[0])
            return
        try:
            self.root = self._spawn()
        except Exception as error:
            write_json_atomic(self.jobdir / LAUNCH_ERROR, {"error": str(error), "at": time.time()})
            return
        self.root_pid = self.root.pid
        try:
            self._write_runtime()
        except Exception as error:
            self._kill_tree_and_reap()
            write_json_atomic(self.jobdir / LAUNCH_ERROR, {
                "error": "runtime.json not written: {}".format(error), "at": time.time()})
            return
        try:
            self._supervise()
        except BaseException:
            # No completion proof after a supervisor failure: leave the job lost,
            # but do not leave its processes behind.
            self._kill_tree_and_reap()
            raise
        stop_reason = None if self.stop is None else self.stop[0]
        oom = False
        if stop_reason is None and self.oom_kills_before is not None:
            sigkilled = (
                self.root_status is not None
                and os.WIFSIGNALED(self.root_status)
                and os.WTERMSIG(self.root_status) == signal.SIGKILL
            )
            # Also handle SIGKILL inside bwrap where bwrap may exit 137 (128+9).
            exit_137 = (
                self.root_status is not None
                and os.WIFEXITED(self.root_status)
                and os.WEXITSTATUS(self.root_status) == 137
            )
            if sigkilled or exit_137:
                after = wait_for_oom_sample(
                    self.pool_host_file,
                    after_time=time.time(),
                    baseline=self.oom_kills_before,
                )
                if after is not None and after > self.oom_kills_before:
                    oom = True
        write_result(self.jobdir, self.boot_id, self.root_status, stop_reason, oom=oom)

    def _spawn(self) -> "subprocess.Popen[bytes]":
        become_subreaper()
        environment = load_environment(self.jobdir)
        script = self.jobdir / SCRIPT
        if not script.is_file():
            raise RuntimeError("missing {}".format(script))
        sandbox = load_sandbox(self.jobdir)
        preexec = None
        if sandbox is not None:
            self.sandboxed = True
            self.pool_host_file = sandbox.get("pool_host_file")
            sample = read_pool_host_oom(self.pool_host_file)
            self.oom_kills_before = sample[0] if sample is not None else None
            argv = build_bwrap_argv(self.jobdir, script, sandbox, environment)
            oom_adj = sandbox.get("oom_score_adj")
            if isinstance(oom_adj, int) and not isinstance(oom_adj, bool):
                preexec = lambda adj=oom_adj: _set_oom_score_adj(adj)
        else:
            argv = ["/bin/bash", str(script)]
        signal.signal(signal.SIGTERM, self._on_terminate)
        signal.signal(signal.SIGINT, self._on_terminate)
        signal.signal(signal.SIGUSR1, self._on_checkpoint)
        log_fd = os.open(str(self.jobdir / OUTPUT), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            # restore_signals (default) gives the job default SIGPIPE/SIGXFSZ;
            # caught signals revert to default across exec.
            return subprocess.Popen(
                argv, cwd=str(self.jobdir), env=environment,
                stdin=subprocess.DEVNULL, stdout=log_fd, stderr=log_fd,
                start_new_session=True,
                preexec_fn=preexec,
            )
        finally:
            os.close(log_fd)

    def _write_runtime(self) -> None:
        stat = proc_stat(self.pid)
        if stat is None:
            raise RuntimeError("cannot read the supervisor's own /proc entry")
        write_json_atomic(self.jobdir / RUNTIME, {
            "job_id": self.jobdir.name,
            "pid": self.pid,
            "pgid": self.root_pid,
            "boot_id": self.boot_id,
            "started_at": time.time(),
            "runner_version": RUNNER_VERSION,
            "pid_start_ticks": stat.start_ticks,
        })

    def _reap(self) -> bool:
        """Reap exited children; False once no child (hence no descendant) is left."""
        while True:
            try:
                pid, status = os.waitpid(-1, os.WNOHANG)
            except ChildProcessError:
                return False
            if pid == 0:
                return True
            self._record(pid, status)

    def _record(self, pid: int, status: int) -> None:
        if self.root is not None and pid == self.root_pid:
            self.root_status = status
            # Tell Popen the child is reaped so it never waits on a reused PID.
            self.root.returncode = os.waitstatus_to_exitcode(status)

    def _supervise(self) -> None:
        while self._reap():
            if self.stop is None:
                self._check_stop()
            if self.stop is not None:
                self._enforce_stop(self.stop[1], self.stop[2])
            elif self.checkpoint_pending:
                self._forward_checkpoint()
            # Stop is sticky: a checkpoint requested during a stop is dropped.
            self.checkpoint_pending = False
            time.sleep(POLL_SECONDS)
        if self.root_status is None:
            raise RuntimeError("job exit status was not observed")

    def _check_stop(self) -> None:
        request = stop_request(self.jobdir)
        if request is None and self.external_stop:
            request = (EXTERNAL_STOP_REASON, EXTERNAL_STOP_GRACE_SECONDS)
        if request is not None:
            self.stop = (request[0], request[1], time.monotonic())

    def _bwrap_wrapper_pids(self, tree: Dict[int, ProcStat]) -> Set[int]:
        """Return the outer bwrap monitor PID and its bwrap PID-1 child inside the namespace.

        With ``--unshare-pid --die-with-parent``, bwrap forks a second bwrap process
        (child of ``root_pid``) that serves as PID 1 inside the namespace and spawns
        the actual job shell beneath it. Signaling either bwrap process with SIGTERM
        tears down the namespace immediately via SIGKILL instead of giving the job
        its checkpoint grace period.
        """
        wrappers: Set[int] = {self.root_pid}
        for pid, stat in tree.items():
            if stat.ppid == self.root_pid:
                try:
                    comm = Path("/proc/{}/comm".format(pid)).read_text().strip()
                except OSError:
                    comm = ""
                if comm == "bwrap":
                    wrappers.add(pid)
        return wrappers

    def _enforce_stop(self, grace: float, since: float) -> None:
        force = time.monotonic() - since >= grace
        tree = descendants(self.pid)
        wrappers = self._bwrap_wrapper_pids(tree) if self.sandboxed else set()
        has_inner = self.sandboxed and any(pid not in wrappers for pid in tree)
        for pid, stat in tree.items():
            if not force and has_inner and pid in wrappers:
                continue
            identity = (pid, stat.start_ticks)
            if force:
                send_signal(pid, stat.start_ticks, signal.SIGKILL)
            elif identity not in self.terminated:
                send_signal(pid, stat.start_ticks, signal.SIGTERM)
                self.terminated.add(identity)

    def _forward_checkpoint(self) -> None:
        # Once the root is reaped its PID may be reused unless the group still
        # has members in our tree, which pins the group ID.
        group_alive = self.root_status is None or any(
            stat.pgid == self.root_pid for stat in descendants(self.pid).values())
        if group_alive:
            try:
                os.killpg(self.root_pid, signal.SIGUSR1)
            except ProcessLookupError:
                pass

    def _kill_tree_and_reap(self) -> None:
        while True:
            for pid, stat in descendants(self.pid).items():
                send_signal(pid, stat.start_ticks, signal.SIGKILL)
            try:
                pid, status = os.waitpid(-1, 0)
            except ChildProcessError:
                return
            self._record(pid, status)


# ------------------------------------------------------------------------- commands


def _detach_stdio() -> None:
    devnull = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(devnull, fd)
    for entry in os.listdir("/proc/self/fd"):
        fd = int(entry)
        if fd > 2:
            try:
                os.close(fd)
            except OSError:
                pass


def _run_detached(jobdir: Path) -> None:
    """Double fork + setsid so the caller (an SSH command) can return."""
    sys.stdout.flush()
    sys.stderr.flush()
    child = os.fork()
    if child:
        os.waitpid(child, 0)
        return
    code = 1
    try:
        os.setsid()
        if os.fork():
            code = 0
        else:
            _detach_stdio()
            os.chdir("/")
            try:
                Supervisor(jobdir).run()
                code = 0
            except BaseException as error:
                if not (jobdir / RUNTIME).exists() and not (jobdir / RESULT).exists():
                    write_json_atomic(jobdir / LAUNCH_ERROR, {"error": str(error), "at": time.time()})
    finally:
        os._exit(code)


def command_launch(jobdir: Path) -> Tuple[dict, int]:
    if not jobdir.is_dir():
        raise CommandError("job directory {} does not exist".format(jobdir))
    if not create_json_exclusive(jobdir / LAUNCH, {"requested_at": time.time()}):
        view = inspect(jobdir)
        view["already_launched"] = True
        return view, 1 if view["state"] == "launch_failed" else 0
    _run_detached(jobdir)
    deadline = time.monotonic() + LAUNCH_TIMEOUT_SECONDS
    view = inspect(jobdir)
    while view["state"] == "starting" and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        view = inspect(jobdir)
    view["already_launched"] = False
    return view, 0 if view["state"] in ("running", "finished") else 1


def command_probe(jobdir: Path) -> Tuple[dict, int]:
    return inspect(jobdir), 0


def command_stop(jobdir: Path, reason: str, grace: float) -> Tuple[dict, int]:
    view = inspect(jobdir)
    if not jobdir.is_dir() or view["state"] in ("finished", "launch_failed"):
        view["stop_reason"] = view.get("result", {}).get("stop_reason")
        view["stop_already_requested"] = (jobdir / STOP).exists()
        return view, 0
    created = create_json_exclusive(
        jobdir / STOP, {"reason": reason, "grace": grace, "requested_at": time.time()})
    stored = stop_request(jobdir)
    if stored is None:
        raise CommandError("{} disappeared".format(jobdir / STOP))
    if view["state"] in ("starting", "running"):
        deadline = time.monotonic() + stored[1] + STOP_WAIT_SLACK_SECONDS
        while view["state"] in ("starting", "running") and time.monotonic() < deadline:
            time.sleep(POLL_SECONDS)
            view = inspect(jobdir)
    view["stop_reason"] = stored[0]
    view["stop_already_requested"] = not created
    return view, 0


def command_signal(jobdir: Path, name: str) -> Tuple[dict, int]:
    view = inspect(jobdir)
    delivered = False
    if view["state"] == "running":
        runtime = view["runtime"]
        delivered = send_signal(runtime["pid"], runtime["pid_start_ticks"], signal.SIGUSR1)
    return {"state": view["state"], "signal": name, "delivered": delivered}, 0


class _JsonArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise CommandError(message)


def _grace(text: str) -> float:
    value = float(text)
    if not value >= 0 or value == float("inf"):
        raise argparse.ArgumentTypeError("grace must be a finite number >= 0")
    return value


def _parser() -> argparse.ArgumentParser:
    parser = _JsonArgumentParser(prog="wh_runner.py", description="Worker Harness job supervisor")
    commands = parser.add_subparsers(dest="command", parser_class=_JsonArgumentParser)
    commands.required = True
    for name in ("launch", "probe"):
        commands.add_parser(name).add_argument("jobdir", type=Path)
    stop = commands.add_parser("stop")
    stop.add_argument("jobdir", type=Path)
    stop.add_argument("--reason", required=True)
    stop.add_argument("--grace", type=_grace, required=True)
    checkpoint = commands.add_parser("signal")
    checkpoint.add_argument("jobdir", type=Path)
    checkpoint.add_argument("--name", required=True, choices=["checkpoint"])
    return parser


def main(argv=None) -> int:
    try:
        args = _parser().parse_args(argv)
        jobdir = args.jobdir.absolute()
        if args.command == "launch":
            view, code = command_launch(jobdir)
        elif args.command == "probe":
            view, code = command_probe(jobdir)
        elif args.command == "stop":
            view, code = command_stop(jobdir, args.reason, args.grace)
        else:
            view, code = command_signal(jobdir, args.name)
    except (CommandError, OSError) as error:
        view, code = {"error": str(error)}, 1
    print(json.dumps(view), flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
