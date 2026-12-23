#!/usr/bin/env python3
"""Worker daemon: reports WorkerReport telemetry to the orchestrator.

Runs inside the worker container (Python >= 3.9, stdlib only). The Tailnet
identity decides who the worker is; everything reported here is telemetry.

    wh_worker_daemon.py              run the daemon
    wh_worker_daemon.py --activity   print the work that a restart would end

The host runs `--activity` before it restarts the container, also in containers
of older images, by passing this file on stdin (`python3 - --activity`).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from collections.abc import Callable, Sequence
from typing import Any

DAEMON_VERSION = "1"
DEFAULT_HEARTBEAT_SECONDS = 30
MIN_HEARTBEAT_SECONDS = 5
MAX_HEARTBEAT_SECONDS = 300
STORAGE_MARKER = ".wh-storage"
STOP_MARKER = "stop-requested"
# Files shared with the host launcher (start-wh.sh). The launcher reads the
# markers as untrusted input, because jobs can write to WH_DIR too.
UPDATE_MARKER = "update-requested"
REPORTED_MARKER = "reported"
UPDATE_RESULT = "result.json"
UPDATE_STATUSES = ("installing", "succeeded", "failed")
UPDATE_MESSAGE_CHARS = 500
# The launcher accepts a marker for 45 s, and the server gives up a minute after sending.
MAX_RESPONSE_SECONDS = 15
UPDATE_ID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
IMAGE_REVISION_FILE = Path("/usr/local/share/wh/revision")
IMAGE_REVISION_CHARS = 64
# Apptainer runs everything through these when --fakeroot has no subordinate IDs.
FAKEROOT_WRAPPER = "/.singularity.d/libs/fakeroot"
FAKEROOT_HELPER = "/.singularity.d/libs/faked"
STARTSCRIPT = "/.singularity.d/startscript"
MACHINE_ID_PATHS = ("/etc/wh-host-machine-id", "/etc/machine-id")
NVIDIA_SMI_COMMANDS = ("nvidia-smi", "/usr/bin/nvidia-smi", "/usr/local/nvidia/bin/nvidia-smi")

# Availability thresholds (busy): small or graphics-only processes do not occupy a GPU.
GPU_PROCESS_IGNORE_MB = 512
GPU_MOSTLY_FREE_FRACTION = 0.90
# nvidia-smi process types: "G" graphics context only (compositor, browser
# rendering), "C" compute (CUDA), "C+G" both. Only compute contexts are workload.
GRAPHICS_ONLY_TYPE = "G"
UNAVAILABLE_VALUES = frozenset({
    "n/a", "[n/a]", "[not supported]", "not supported", "unknown",
    "insufficient permissions", "[insufficient permissions]", "permission denied",
})
ACTIVITY_FIELDS = ("memory_used_mb", "utilization_percent", "busy", "workload_process_count")

log = logging.getLogger("wh-worker-daemon")


# ── nvidia-smi XML ───────────────────────────────────────────────────


def _required_text(node: ET.Element, path: str) -> str:
    value = (node.findtext(path) or "").strip()
    if not value or value.lower() in UNAVAILABLE_VALUES:
        raise ValueError(f"missing or unsupported GPU field: {path}")
    return value


def _memory_mib(node: ET.Element, path: str) -> int:
    amount, unit = _required_text(node, path).split()
    scale = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}[unit]
    value = int(amount)
    if value < 0:
        raise ValueError("negative GPU memory")
    return int(value * scale)


def _fail_closed(gpu: dict[str, Any]) -> dict[str, Any]:
    for field in ACTIVITY_FIELDS:
        gpu[field] = None
    gpu["display_only"] = False
    gpu["activity_valid"] = False
    return gpu


def parse_gpu(node: ET.Element) -> dict[str, Any]:
    """Parse one <gpu>; any doubt about activity makes activity_valid false."""
    gpu: dict[str, Any] = {
        "index": None, "uuid": "", "name": "", "memory_total_mb": None,
        "memory_used_mb": None, "utilization_percent": None, "busy": None,
        "workload_process_count": None, "display_only": False, "activity_valid": False,
    }
    try:
        index_path = "index" if node.find("index") is not None else "minor_number"
        index = int(_required_text(node, index_path))
        if index < 0:
            raise ValueError("negative GPU index")
        gpu["index"] = index
        gpu["uuid"] = _required_text(node, "uuid")
        gpu["name"] = _required_text(node, "product_name")
        total_mb = _memory_mib(node, "fb_memory_usage/total")
        gpu["memory_total_mb"] = total_mb
        used_mb = _memory_mib(node, "fb_memory_usage/used")

        utilization = _required_text(node, "utilization/gpu_util").split()
        if len(utilization) != 2 or utilization[1] != "%":
            raise ValueError("invalid GPU utilization")
        percent = float(utilization[0])
        if not 0 <= percent <= 100:
            raise ValueError("invalid GPU utilization")

        # MIG slices do not describe the whole physical GPU.
        mig = node.find("mig_mode")
        if mig is not None and (mig.findtext("current_mig") or "").strip() not in {"Disabled", "N/A"}:
            raise ValueError("MIG telemetry is not whole-GPU telemetry")

        processes = node.find("processes")
        if processes is None or (processes.text or "").strip():
            raise ValueError("GPU process inventory unavailable")
        ignored_mb = 0
        significant = False
        workload_count = 0
        entries = list(processes)
        for process in entries:
            if process.tag != "process_info":
                raise ValueError("unrecognized GPU process inventory")
            if int(_required_text(process, "pid")) <= 0:
                raise ValueError("invalid GPU process PID")
            process_type = _required_text(process, "type")
            memory_mb = _memory_mib(process, "used_memory")
            # Classify by context type, not by name: from inside the worker's PID
            # namespace nvidia-smi cannot resolve host process names at all.
            if process_type == GRAPHICS_ONLY_TYPE:
                ignored_mb += memory_mb
                continue
            workload_count += 1
            if memory_mb < GPU_PROCESS_IGNORE_MB:
                ignored_mb += memory_mb
            else:
                significant = True
        mostly_free_limit_mb = max(GPU_PROCESS_IGNORE_MB, round(total_mb * (1.0 - GPU_MOSTLY_FREE_FRACTION)))
        gpu["memory_used_mb"] = used_mb
        gpu["utilization_percent"] = percent
        gpu["busy"] = significant or max(0, used_mb - ignored_mb) > mostly_free_limit_mb
        gpu["workload_process_count"] = workload_count
        gpu["display_only"] = bool(entries) and workload_count == 0
        gpu["activity_valid"] = True
        return gpu
    except (ValueError, KeyError, OverflowError):
        return _fail_closed(gpu)


def parse_nvidia_smi_xml(xml_bytes: bytes) -> list[dict[str, Any]]:
    """Parse `nvidia-smi -q -x`. Raises ValueError when the document is unusable."""
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as error:
        raise ValueError(f"invalid nvidia-smi XML: {error}") from error
    if root.tag != "nvidia_smi_log":
        raise ValueError("unexpected nvidia-smi XML root")
    gpus = [parse_gpu(node) for node in root.findall("gpu")]
    try:
        attached = int(_required_text(root, "attached_gpus"))
    except ValueError:
        attached = -1
    # Duplicates or a truncated inventory cannot describe the machine.
    if (
        attached != len(gpus)
        or len({gpu["index"] for gpu in gpus}) != len(gpus)
        or len({gpu["uuid"] for gpu in gpus}) != len(gpus)
    ):
        gpus = [_fail_closed(gpu) for gpu in gpus]
    return gpus


def gpus_after_query_failure(previous: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the known inventory but never claim its activity is known."""
    return [_fail_closed(dict(gpu)) for gpu in previous]


def resolve_visible_gpus(gpus: Sequence[dict[str, Any]], visible: str) -> list[str]:
    """Map a CUDA device mask to the UUIDs of the physical GPUs it names, in mask order.

    Entries are CUDA ordinals or GPU UUIDs. An ordinal is a position in the
    inventory as this container enumerates it (nvidia-smi lists GPUs in PCI
    bus order, which ``CUDA_DEVICE_ORDER=PCI_BUS_ID`` makes CUDA's order too).
    Inside a device-constrained allocation that enumeration holds only the
    allocated GPUs, so ordinal 0 can be physical GPU 3: never compare
    ordinals with nvidia-smi minor numbers. Raises ValueError for entries
    that name no GPU, name one twice, or name a GPU without a UUID.
    """
    uuids: list[str] = []
    for entry in (item.strip() for item in visible.split(",")):
        if not entry:
            continue
        if entry.isdigit():
            position = int(entry)
            if position >= len(gpus):
                raise ValueError(f"CUDA device {entry} is not visible (container sees {len(gpus)} GPUs)")
            uuid_value = gpus[position]["uuid"]
        else:
            matches = [gpu["uuid"] for gpu in gpus if gpu["uuid"] and gpu["uuid"] == entry]
            if not matches:
                raise ValueError(f"CUDA device {entry} is not visible")
            uuid_value = matches[0]
        if not uuid_value:
            raise ValueError(f"CUDA device {entry} reports no UUID")
        if uuid_value in uuids:
            raise ValueError(f"CUDA device {entry} is listed twice")
        uuids.append(uuid_value)
    return uuids


def allocated_gpus(gpus: Sequence[dict[str, Any]], uuids: Sequence[str] | None) -> list[dict[str, Any]]:
    """The allocation's GPUs (all GPUs when unrestricted), identified by UUID, in allocation order."""
    if uuids is None:
        return list(gpus)
    by_uuid = {gpu["uuid"]: gpu for gpu in gpus}
    return [by_uuid[value] for value in uuids if value in by_uuid]


Runner = Callable[[Sequence[str]], bytes]


def _run_command(argv: Sequence[str]) -> bytes:
    return subprocess.run(list(argv), check=True, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, timeout=10).stdout


def collect_gpus(previous: Sequence[dict[str, Any]], run: Runner = _run_command) -> list[dict[str, Any]]:
    """No nvidia-smi → no GPUs. A failing query keeps the inventory, fail closed."""
    found = False
    for command in NVIDIA_SMI_COMMANDS:
        try:
            return parse_nvidia_smi_xml(run([command, "-q", "-x"]))
        except FileNotFoundError:
            continue
        except (OSError, subprocess.SubprocessError, ValueError) as error:
            found = True
            log.warning("GPU query via %s failed: %s", command, error)
            break
    return gpus_after_query_failure(previous) if found else []


# ── /proc parsing ────────────────────────────────────────────────────


def parse_proc_stat_cpu(text: str) -> tuple[int, int]:
    """Return (busy_ticks, total_ticks) from the aggregate `cpu` line."""
    for line in text.splitlines():
        fields = line.split()
        if fields and fields[0] == "cpu":
            values = [int(value) for value in fields[1:]]
            idle = values[3] + (values[4] if len(values) > 4 else 0)
            # guest/guest_nice are already part of user/nice.
            total = sum(values[:8])
            return total - idle, total
    raise ValueError("no aggregate cpu line in /proc/stat")


def cpu_used_percent(before: tuple[int, int], after: tuple[int, int]) -> float:
    busy = after[0] - before[0]
    total = after[1] - before[1]
    if total <= 0:
        return 0.0
    return round(min(100.0, max(0.0, 100.0 * busy / total)), 1)


def parse_loadavg(text: str) -> float:
    return float(text.split()[0])


def parse_meminfo(text: str) -> dict[str, float]:
    values: dict[str, int] = {}
    for line in text.splitlines():
        key, _, rest = line.partition(":")
        parts = rest.split()
        if parts:
            values[key.strip()] = int(parts[0])
    total_kib = values["MemTotal"]
    available_kib = values.get("MemAvailable", values.get("MemFree", 0))
    gib = 1024 ** 2
    return {
        "total_gb": round(total_kib / gib, 1),
        "used_gb": round(max(0, total_kib - available_kib) / gib, 1),
    }


def usable_cpu_count() -> int:
    try:
        return len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return os.cpu_count() or 1


def disk_usage(path: Path) -> dict[str, float]:
    usage = shutil.disk_usage(str(path))
    return {"total_gb": round(usage.total / 1024 ** 3, 1), "used_gb": round(usage.used / 1024 ** 3, 1)}


def statvfs_gb(path: str, statvfs: Callable[[str], os.statvfs_result] = os.statvfs) -> tuple[float, float]:
    """(total_gb, free_gb) of the filesystem holding `path`; free = available to this user."""
    st = statvfs(path)
    return round(st.f_blocks * st.f_frsize / 1024 ** 3, 1), round(st.f_bavail * st.f_frsize / 1024 ** 3, 1)


def split_names(value: str | None) -> list[str]:
    return [item for item in (value or "").split(",") if item]


def local_volumes(names: Sequence[str], statvfs: Callable[[str], os.statvfs_result] = os.statvfs,
                  local_dir: str = "/local") -> list[dict[str, Any]]:
    """Local disks the launcher mounted at /local/<name>; unreadable ones are skipped."""
    volumes = []
    for name in names:
        path = f"{local_dir}/{name}"
        try:
            total_gb, free_gb = statvfs_gb(path, statvfs)
        except OSError as error:
            log.warning("local volume %s: %s", path, error)
            continue
        volumes.append({"name": name, "path": path, "total_gb": total_gb, "free_gb": free_gb})
    return volumes


def cache_path(home: Path) -> str | None:
    """Target of $HOME/.cache when it is a symlink into /data or /local."""
    try:
        target = os.readlink(home / ".cache")
    except OSError:
        return None
    target = os.path.normpath(os.path.join(str(home), target))
    return target if target.startswith(("/data/", "/local/")) else None


OVERLAY_KINDS = ("dir", "image", "tmpfs", "none")


def overlay_status(kind: str | None, size_mb: str | None,
                   statvfs: Callable[[str], os.statvfs_result] = os.statvfs) -> dict[str, Any]:
    """The writable root filesystem: overlayfs reports its upper layer's
    filesystem for `/` (the overlay directory's disk, the ext3 image or the tmpfs)."""
    kind = kind if kind in OVERLAY_KINDS else "none"
    free_mb = None
    if kind != "none":
        try:
            st = statvfs("/")
            free_mb = st.f_bavail * st.f_frsize // 1024 ** 2
        except OSError:
            pass
    return {"kind": kind, "size_mb": int(size_mb) if size_mb and size_mb.isdigit() else None, "free_mb": free_mb}


# ── Work in this container ───────────────────────────────────────────

@dataclass(frozen=True)
class Process:
    pid: int
    ppid: int
    start_ticks: int
    argv: tuple[str, ...]

@dataclass(frozen=True)
class Work:
    """What a restart of the container would end, one process for each item."""

    jobs: tuple[Process, ...]
    sessions: tuple[Process, ...]

    def counts(self) -> dict[str, int]:
        return {"jobs": len(self.jobs), "sessions": len(self.sessions)}

def read_processes(proc: Path = Path("/proc")) -> dict[int, Process]:
    """Live processes of this PID namespace. A zombie has ended and does no work."""
    processes = {}
    for entry in os.listdir(proc):
        if not entry.isdigit():
            continue
        try:
            stat = (proc / entry / "stat").read_text(errors="replace")
            # comm may contain spaces and ')'; fields start after the last ')'.
            fields = stat[stat.rfind(")") + 2:].split()
            state, ppid, start_ticks = fields[0], int(fields[1]), int(fields[19])
        except (OSError, ValueError, IndexError):
            continue  # exited during the pass
        if state in ("Z", "X"):
            continue
        try:
            command = (proc / entry / "cmdline").read_bytes().decode(errors="replace")
        except OSError:
            command = ""
        argv = tuple(command.rstrip("\0").split("\0"))
        processes[int(entry)] = Process(int(entry), ppid, start_ticks, argv)
    return processes

def _names(process: Process) -> list[str]:
    """Base names of the program and, for scripts, of the script."""
    return [os.path.basename(argument) for argument in process.argv[:2]]

def _job_directory(process: Process) -> str | None:
    """The job of a `python3 .../wh_runner-<hash>.py launch <jobdir>` process.

    The launch command, its child and the supervisor all keep this command line.
    """
    argv = process.argv
    if len(argv) >= 4 and _names(process)[1].startswith("wh_runner") and argv[2] == "launch":
        return argv[3]
    return None

def find_work(processes: dict[int, Process], own_pid: int) -> Work:
    """Everything that is not part of the worker itself.

    The worker is PID 1, the entrypoint with its children, the SSH listeners, the
    host's `--activity` checks and `own_pid` with its parents. All other processes
    form trees. A tree with a runner `launch` process belongs to that job. Every other
    tree is a session: a child of tailscaled (Tailscale SSH) or of a listener (tailcat), a command of
    `apptainer exec`, or a process that stayed after its session (tmux, nohup, the
    rest of a job whose supervisor was killed). When the entrypoint has ended,
    tailscaled and the daemon can still run as children of PID 1.

    With Apptainer's fakeroot wrapper, the entrypoint is a child of the wrapper of the
    startscript. A session has its own wrapper and counts. Each one leaves a helper that
    does no work.
    """
    wrappers = {process.pid for process in processes.values() if process.ppid == 1
                and process.argv[1:2] == (FAKEROOT_WRAPPER,) and process.argv[-1] == STARTSCRIPT}
    children: dict[int, list[Process]] = {}
    for process in processes.values():
        children.setdefault(process.ppid, []).append(process)
    worker = {1, *wrappers}
    pid = own_pid
    while pid in processes and pid not in worker:
        worker.add(pid)
        pid = processes[pid].ppid
    for process in processes.values():
        if process.ppid > 1 and process.ppid not in wrappers:
            continue
        names = _names(process)
        listener = process.argv[:2] == ("tailcat", "serve") and "wh-session" in process.argv
        tailscaled = names[0] == "tailscaled" and process.argv[1:2] != ("be-child",)
        helper = process.ppid == 1 and process.argv[0] == FAKEROOT_HELPER
        if listener or tailscaled or helper or process.argv[1:] == ("-", "--activity"):
            worker.add(process.pid)
        elif "wh-entrypoint" in names or "wh_worker_daemon.py" in names:
            worker.add(process.pid)
            pending = list(children.get(process.pid, ()))
            while pending:
                child = pending.pop()
                worker.add(child.pid)
                if _names(child)[0] != "tailscaled":
                    pending.extend(children.get(child.pid, ()))
    trees: dict[int, list[Process]] = {}
    for process in processes.values():
        if process.pid in worker:
            continue
        root = process
        for _ in processes:  # bounded: PIDs can be reused during the pass
            if root.ppid in worker or root.ppid not in processes:
                break
            root = processes[root.ppid]
        trees.setdefault(root.pid, []).append(process)
    jobs: dict[str, Process] = {}
    sessions = []
    for root_pid, tree in sorted(trees.items()):
        launches = [(directory, process) for process in tree if (directory := _job_directory(process)) is not None]
        for directory, process in launches:
            jobs.setdefault(directory, process)
        if not launches:
            sessions.append(processes[root_pid])
    return Work(tuple(jobs.values()), tuple(sessions))

def current_work() -> Work:
    """One pass over /proc can miss a process that forks at that moment, as the
    runner does twice at a launch. Only three empty passes prove that nothing runs."""
    work = Work((), ())
    for _ in range(3):
        work = find_work(read_processes(), os.getpid())
        if work.jobs or work.sessions:
            break
    return work

def describe_work(work: Work) -> str:
    """`jobs=N sessions=N`, then one line for each. Commands are untrusted text for a terminal."""
    uptime = float(Path("/proc/uptime").read_text().split()[0])
    ticks = os.sysconf("SC_CLK_TCK")
    lines = ["jobs={jobs} sessions={sessions}".format(**work.counts())]
    for kind, items in (("job", work.jobs), ("session", work.sessions)):
        for process in items:
            started = time.time() - uptime + process.start_ticks / ticks
            command = "".join(c if c.isprintable() else " " for c in " ".join(process.argv))
            lines.append(f"{kind} pid={process.pid} started={time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(started))}"
                         f" command={command[:200]}")
    return "\n".join(lines)

# ── Image updates (performed by start-wh.sh on the host) ─────────────

def image_revision(path: Path = IMAGE_REVISION_FILE) -> str | None:
    """Git revision written by worker/image/build-sif.sh."""
    try:
        return path.read_text().strip()[:IMAGE_REVISION_CHARS] or None
    except OSError:
        return None

def read_update_result(update_dir: Path | None) -> dict[str, str] | None:
    """The last update of this worker, as the launcher recorded it."""
    if update_dir is None:
        return None
    try:
        result = json.loads((update_dir / UPDATE_RESULT).read_text())
        if not UPDATE_ID.fullmatch(result["id"]) or result["status"] not in UPDATE_STATUSES:
            raise ValueError("unexpected content")
        return {"id": result["id"], "status": result["status"],
                "message": str(result.get("message", ""))[:UPDATE_MESSAGE_CHARS]}
    except FileNotFoundError:
        return None
    except (OSError, ValueError, KeyError, TypeError) as error:
        log.warning("cannot read the update result: %s", error)
        return None

def write_marker(path: Path, content: str) -> None:
    """The launcher must never see a half-written marker, and a directory that a job put in
    its place must not block it."""
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}")
    temporary.write_text(content)
    try:
        os.replace(temporary, path)
    except IsADirectoryError:
        os.rename(path, path.with_name(f".old-{uuid.uuid4()}"))
        os.replace(temporary, path)

def boot_seconds() -> float:
    """Time since the boot. Unlike the monotonic clock it goes on while the host is suspended."""
    return time.clock_gettime(time.CLOCK_BOOTTIME)

def request_update(config: Config, update: Any, reported_at: float) -> None:
    """Pass an update from the heartbeat response on to the launcher, unless work started meanwhile.

    `reported_at` is the `boot_seconds` of the report that was answered."""
    if config.update_dir is None or not isinstance(update, dict):
        return
    update_id = update.get("id")
    if not isinstance(update_id, str) or not UPDATE_ID.fullmatch(update_id):
        log.warning("ignoring an update without a valid id")
        return
    result = read_update_result(config.update_dir)
    if result is not None and result["id"] == update_id:
        return  # the launcher has it; the server learns the status from the next report
    force = update.get("force") is True
    if not force:
        counts = current_work().counts()
        if any(counts.values()):
            log.info("update %s waits: %s", update_id, counts)
            return
    if boot_seconds() - reported_at > MAX_RESPONSE_SECONDS:
        log.warning("ignoring update %s: the response is too old; the server repeats it", update_id)
        return
    log.info("requesting update %s from the host%s", update_id, " (forced)" if force else "")
    write_marker(config.wh_dir / UPDATE_MARKER, update_id + "\n" + ("force\n" if force else ""))

# ── Identity ─────────────────────────────────────────────────────────

def machine_id_hash(paths: Sequence[str] = MACHINE_ID_PATHS) -> str | None:
    """sha256 hex of the trimmed host machine-id (bind-mounted path first)."""
    for path in paths:
        try:
            value = Path(path).read_text().strip()
        except OSError:
            continue
        if value:
            return hashlib.sha256(value.encode()).hexdigest()
    return None


def load_or_create_worker_id(path: Path) -> str:
    try:
        existing = path.read_text().strip()
    except FileNotFoundError:
        existing = ""
    if existing:
        return existing
    path.parent.mkdir(parents=True, exist_ok=True)
    worker_id = str(uuid.uuid4())
    temporary = path.with_name(f".{path.name}.{os.getpid()}")
    temporary.write_text(worker_id + "\n")
    try:
        # link() fails when a concurrent daemon already persisted an ID.
        os.link(temporary, path)
    except FileExistsError:
        pass
    finally:
        temporary.unlink()
    return path.read_text().strip()


def read_boot_id() -> str:
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return ""


# ── Storage markers ──────────────────────────────────────────────────


def storage_roots(env_value: str | None, data_dir: Path = Path("/data")) -> list[Path]:
    if env_value:
        return [Path(item) for item in env_value.split(":") if item]
    try:
        children = sorted(data_dir.iterdir())
    except OSError:
        return []
    return [child for child in children if child.is_dir() and not child.is_symlink()]


def read_marker(root: Path) -> str | None:
    try:
        with (root / STORAGE_MARKER).open("r", encoding="utf-8") as handle:
            first_line = handle.readline().strip()
        return str(uuid.UUID(first_line))
    except (OSError, ValueError, UnicodeDecodeError):
        return None


def scan_storages(roots: Sequence[Path]) -> list[dict[str, str]]:
    found = []
    for root in roots:
        storage_id = read_marker(root)
        if storage_id is not None:
            found.append({"storage_id": storage_id, "path": str(root)})
    return found


# ── Report and heartbeat ─────────────────────────────────────────────


@dataclass(frozen=True)
class Config:
    wh_dir: Path
    registration_url: str
    name: str
    ssh_user: str
    worker_id: str | None
    lease_id: str | None
    lease_token_file: Path | None
    storage_roots: str | None
    visible_gpus: str | None
    proxy: str | None
    gpu_count: int | None = None
    # Names of local disks at /local/<name>, home folders bound into the worker
    # home, and the writable root filesystem (all set by start-wh.sh).
    local_volumes: tuple[str, ...] = ()
    home_mounts: tuple[str, ...] = ()
    overlay_kind: str | None = None
    overlay_size_mb: str | None = None
    home: Path = Path("/root")
    pool_host_file: Path | None = None
    # Set only by a launcher that can update the image: where it records results.
    update_dir: Path | None = None
    # Names this start of the container, see `reported`.
    start_id: str | None = None

    @property
    def harness_dir(self) -> Path:
        return self.wh_dir / "harness"

    @property
    def worker_id_file(self) -> Path:
        return self.wh_dir / "worker-id"

    @property
    def stop_marker(self) -> Path:
        return self.wh_dir / STOP_MARKER

    @classmethod
    def from_env(cls, env: dict[str, str]) -> "Config":
        def optional(key: str) -> str | None:
            value = env.get(key, "").strip()
            return value or None

        registration_url = optional("WH_REGISTRATION_URL")
        hostname = optional("WH_WORKER_NAME")
        if not registration_url or not hostname:
            raise ValueError("WH_REGISTRATION_URL and WH_WORKER_NAME are required")
        token_file = optional("WH_LEASE_TOKEN_FILE")
        gpu_count = optional("WH_LEASE_GPU_COUNT")
        if gpu_count is not None and not gpu_count.isdigit():
            raise ValueError("WH_LEASE_GPU_COUNT must be a non-negative integer")
        return cls(
            wh_dir=Path(optional("WH_DIR") or "/var/lib/wh"),
            registration_url=registration_url,
            # WH_WORKER_NAME is the Tailnet hostname; the display name, when
            # given, is what the orchestrator shows.
            name=optional("WH_DISPLAY_NAME") or hostname,
            ssh_user=optional("SSH_USER") or optional("USER") or "root",
            worker_id=optional("WH_WORKER_ID"),
            lease_id=optional("WH_LEASE_ID"),
            lease_token_file=Path(token_file) if token_file else None,
            storage_roots=optional("WH_STORAGE_ROOTS"),
            # Set (possibly empty) only for leases: report just the allocated GPUs.
            visible_gpus=env.get("WH_VISIBLE_GPUS"),
            proxy=optional("WH_PROXY"),
            gpu_count=int(gpu_count) if gpu_count is not None else None,
            local_volumes=tuple(split_names(env.get("WH_LOCAL_VOLUMES"))),
            home_mounts=tuple(split_names(env.get("WH_HOME_MOUNTS"))),
            overlay_kind=optional("WH_OVERLAY_KIND"),
            overlay_size_mb=optional("WH_OVERLAY_SIZE_MB"),
            home=Path(optional("HOME") or "/root"),
            pool_host_file=Path(p) if (p := optional("WH_POOL_HOST_FILE")) else None,
            update_dir=Path(p) if (p := optional("WH_UPDATE_DIR")) else None,
            start_id=optional("WH_START_ID"),
        )


POOL_HOST_STALE_SECONDS = 60.0


def read_pool_host(path: Path | None, *, now: float | None = None) -> dict[str, Any] | None:
    """Read host pool watcher state; fail-safe to ``owner_active=True`` if missing or stale."""
    if path is None:
        return None
    now = time.time() if now is None else now
    try:
        data = json.loads(path.read_text())
        if not isinstance(data, dict):
            raise ValueError("not a JSON object")
        updated_at = data.get("updated_at")
        if not isinstance(updated_at, (int, float)) or (now - float(updated_at)) > POOL_HOST_STALE_SECONDS:
            return {
                "owner_active": True,
                "owner_active_reason": "watcher_stale",
                "memory_limit_mb": data.get("memory_limit_mb"),
                "oom_kill_count": data.get("oom_kill_count"),
                "pool_gpu_uuids": list(data.get("pool_gpu_uuids") or []),
            }
        return {
            "owner_active": bool(data.get("owner_active", False)),
            "owner_active_reason": data.get("owner_active_reason"),
            "memory_limit_mb": data.get("memory_limit_mb"),
            "oom_kill_count": data.get("oom_kill_count"),
            "pool_gpu_uuids": list(data.get("pool_gpu_uuids") or []),
        }
    except (OSError, ValueError):
        return {
            "owner_active": True,
            "owner_active_reason": "watcher_stale",
            "memory_limit_mb": None,
            "oom_kill_count": None,
            "pool_gpu_uuids": [],
        }


def build_report(
    *,
    worker_id: str,
    config: Config,
    machine_hash: str | None,
    boot_id: str,
    gpus: Sequence[dict[str, Any]],
    cpu: dict[str, Any],
    ram: dict[str, float],
    disk: dict[str, float],
    storages: Sequence[dict[str, str]],
    local_volumes: Sequence[dict[str, Any]] = (),
    cache_path: str | None = None,
    overlay: dict[str, Any] | None = None,
    pool_host: dict[str, Any] | None = None,
    revision: str | None = None,
    activity: dict[str, int] | None = None,
    update_result: dict[str, str] | None = None,
) -> dict[str, Any]:
    report: dict[str, Any] = {
        "worker_id": worker_id,
        "name": config.name,
        "ssh_user": config.ssh_user,
        "harness_dir": str(config.harness_dir),
        "machine_id_hash": machine_hash,
        "boot_id": boot_id,
        "daemon_version": DAEMON_VERSION,
        "gpus": [dict(gpu) for gpu in gpus],
        "cpu": dict(cpu),
        "ram": dict(ram),
        "disk": dict(disk),
        "storages": [dict(storage) for storage in storages],
        "local_volumes": [dict(volume) for volume in local_volumes],
        "cache_path": cache_path,
        "home_mounts": list(config.home_mounts),
        "overlay": dict(overlay) if overlay is not None else {"kind": "none", "size_mb": None, "free_mb": None},
        "image_revision": revision,
        "update_supported": config.update_dir is not None,
        "activity": activity,
        "update_result": update_result,
    }
    if config.lease_id:
        report["lease_id"] = config.lease_id
    if pool_host is not None:
        report["pool_host"] = dict(pool_host)
    return report


def request_headers(lease_token_file: Path | None) -> dict[str, str]:
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if lease_token_file is not None:
        token = lease_token_file.read_text().strip()
        if not token:
            raise ValueError(f"lease token file is empty: {lease_token_file}")
        headers["Authorization"] = f"Bearer {token}"
    return headers


def heartbeat_interval(response: dict[str, Any]) -> int:
    value = response.get("heartbeat_seconds", DEFAULT_HEARTBEAT_SECONDS)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return DEFAULT_HEARTBEAT_SECONDS
    return int(min(MAX_HEARTBEAT_SECONDS, max(MIN_HEARTBEAT_SECONDS, value)))


def post_report(config: Config, report: dict[str, Any], timeout: float = 15) -> dict[str, Any]:
    url = config.registration_url.rstrip("/") + "/register"
    request = urllib.request.Request(
        url, data=json.dumps(report).encode(), method="POST",
        headers=request_headers(config.lease_token_file),
    )
    proxies = {"http": config.proxy, "https": config.proxy} if config.proxy else {}
    opener = urllib.request.build_opener(urllib.request.ProxyHandler(proxies))
    with opener.open(request, timeout=timeout) as response:
        return json.loads(response.read().decode() or "{}")


class StartupError(Exception):
    """The worker cannot serve its lease; reported once, then the daemon exits."""


class TelemetrySampler:
    """Holds the state needed between samples (CPU ticks, GPU inventory, allocation)."""

    def __init__(self, config: Config) -> None:
        self.config = config
        # Full inventory as last seen (kept for fail-closed reports after a query failure).
        self.gpus: list[dict[str, Any]] = []
        # UUIDs of the allocation's GPUs; None = every GPU (persistent workers).
        self.allocation: list[str] | None = None
        self.cpu_ticks = parse_proc_stat_cpu(Path("/proc/stat").read_text())
        time.sleep(0.5)

    def resolve_allocation(self) -> None:
        """Bind the lease's device mask to physical GPUs; StartupError if it does not match the lease."""
        visible = self.config.visible_gpus
        if visible is None:
            return
        self.gpus = collect_gpus(self.gpus)
        try:
            uuids = resolve_visible_gpus(self.gpus, visible)
        except ValueError as error:
            raise StartupError(f"cannot resolve allocated GPUs {visible!r}: {error}") from error
        expected = self.config.gpu_count
        if expected is not None and len(uuids) != expected:
            raise StartupError(
                f"lease needs {expected} GPUs but the allocation exposes {len(uuids)} ({visible!r})"
            )
        self.allocation = uuids

    def sample(self, worker_id: str, startup_error: str | None = None) -> dict[str, Any]:
        ticks = parse_proc_stat_cpu(Path("/proc/stat").read_text())
        cpu = {
            "cores": usable_cpu_count(),
            "load1": parse_loadavg(Path("/proc/loadavg").read_text()),
            "used_percent": cpu_used_percent(self.cpu_ticks, ticks),
        }
        self.cpu_ticks = ticks
        if startup_error is None:
            self.gpus = collect_gpus(self.gpus)
        allocation = self.allocation
        if allocation is None and self.config.visible_gpus is not None:
            allocation = []  # unresolved lease allocation: claim no GPU
        report = build_report(
            worker_id=worker_id,
            config=self.config,
            machine_hash=machine_id_hash(),
            boot_id=read_boot_id(),
            gpus=allocated_gpus(self.gpus, allocation),
            cpu=cpu,
            ram=parse_meminfo(Path("/proc/meminfo").read_text()),
            disk=disk_usage(self.config.wh_dir),
            storages=scan_storages(storage_roots(self.config.storage_roots)),
            local_volumes=local_volumes(self.config.local_volumes),
            cache_path=cache_path(self.config.home),
            overlay=overlay_status(self.config.overlay_kind, self.config.overlay_size_mb),
            pool_host=read_pool_host(self.config.pool_host_file),
            revision=image_revision(),
            activity=current_work().counts(),
            update_result=read_update_result(self.config.update_dir),
        )

        if startup_error is not None:
            report["startup_error"] = startup_error
        return report


STARTUP_GPU_ATTEMPTS = 3
STARTUP_GPU_RETRY_SECONDS = 2.0
STARTUP_ERROR_EXIT = 3


def report_startup_error(config: Config, sampler: TelemetrySampler, worker_id: str, message: str) -> int:
    """Tell the orchestrator why this worker will never become ready, then exit non-zero."""
    log.error("refusing readiness: %s", message)
    try:
        post_report(config, sampler.sample(worker_id, startup_error=message))
    except urllib.error.HTTPError as error:
        log.warning("startup error report rejected: %s", error.code)
    except (OSError, ValueError) as error:
        log.warning("startup error report failed: %s", error)
    return STARTUP_ERROR_EXIT


def run(config: Config, stop: threading.Event) -> int:
    config.harness_dir.mkdir(parents=True, exist_ok=True)
    worker_id = config.worker_id or load_or_create_worker_id(config.worker_id_file)
    log.info("worker %s (%s) reporting to %s", worker_id, config.name, config.registration_url)
    sampler = TelemetrySampler(config)
    # A transient nvidia-smi failure must not fail the lease; a wrong allocation must.
    for attempt in range(1, STARTUP_GPU_ATTEMPTS + 1):
        try:
            sampler.resolve_allocation()
            break
        except StartupError as error:
            if attempt == STARTUP_GPU_ATTEMPTS:
                return report_startup_error(config, sampler, worker_id, str(error))
            log.warning("%s; retrying", error)
            if stop.wait(STARTUP_GPU_RETRY_SECONDS):
                return 0
    if sampler.allocation is not None:
        log.info("allocated GPUs: %s", ",".join(sampler.allocation) or "(none)")
    reported = False
    while not stop.is_set():
        interval = DEFAULT_HEARTBEAT_SECONDS
        try:
            report = sampler.sample(worker_id)
            reported_at = boot_seconds()
            response = post_report(config, report)
            interval = heartbeat_interval(response)
            if not reported and config.start_id is not None:
                # The launcher accepts a new image when this names its start.
                write_marker(config.wh_dir / REPORTED_MARKER, config.start_id + "\n")
            reported = True
            if response.get("stop_requested") is True:
                log.info("orchestrator requested stop")
                write_marker(config.stop_marker, f"{time.time()}\n")
                return 0
            request_update(config, response.get("update"), reported_at)
        except urllib.error.HTTPError as error:
            body = error.read().decode(errors="replace")[:500]
            log.warning("registration rejected: %s %s", error.code, body)
        except (OSError, ValueError) as error:
            log.warning("registration failed: %s", error)
        stop.wait(interval)
    return 0


def main() -> int:
    if sys.argv[1:] == ["--activity"]:
        print(describe_work(current_work()))
        return 0
    logging.basicConfig(level=logging.INFO, format="[wh-worker-daemon] %(asctime)s %(levelname)s %(message)s")
    try:
        config = Config.from_env(dict(os.environ))
    except ValueError as error:
        log.error("%s", error)
        return 2
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    return run(config, stop)


if __name__ == "__main__":
    sys.exit(main())
