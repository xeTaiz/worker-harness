#!/usr/bin/env python3
"""Worker daemon: reports WorkerReport telemetry to the orchestrator.

Runs inside the worker container (Python >= 3.9, stdlib only). The Tailnet
identity decides who the worker is; everything reported here is telemetry.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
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
MACHINE_ID_PATHS = ("/etc/wh-host-machine-id", "/etc/machine-id")
NVIDIA_SMI_COMMANDS = ("nvidia-smi", "/usr/bin/nvidia-smi", "/usr/local/nvidia/bin/nvidia-smi")

# Availability thresholds (busy): small or display processes do not occupy a GPU.
GPU_PROCESS_IGNORE_MB = 512
GPU_MOSTLY_FREE_FRACTION = 0.90
DISPLAY_PROCESS_NAMES = frozenset({"xorg", "xwayland", "gnome-shell", "kwin_wayland"})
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
            # An unresolvable name (other users' processes, PID namespaces)
            # counts as workload: unknown activity never looks idle.
            executable = Path((process.findtext("process_name") or "").strip()).name.lower()
            display = process_type == "G" and executable in DISPLAY_PROCESS_NAMES
            if memory_mb < GPU_PROCESS_IGNORE_MB or executable in DISPLAY_PROCESS_NAMES:
                ignored_mb += memory_mb
            else:
                significant = True
            if not display:
                workload_count += 1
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


def filter_visible_gpus(gpus: list[dict[str, Any]], visible: str | None) -> list[dict[str, Any]]:
    """Restrict the inventory to a lease's devices (indices or UUIDs, comma-separated)."""
    if visible is None:
        return gpus
    wanted = {item.strip() for item in visible.split(",") if item.strip()}
    return [gpu for gpu in gpus if str(gpu["index"]) in wanted or gpu["uuid"] in wanted]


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
        name = optional("WH_WORKER_NAME")
        if not registration_url or not name:
            raise ValueError("WH_REGISTRATION_URL and WH_WORKER_NAME are required")
        token_file = optional("WH_LEASE_TOKEN_FILE")
        return cls(
            wh_dir=Path(optional("WH_DIR") or "/var/lib/wh"),
            registration_url=registration_url,
            name=name,
            ssh_user=optional("SSH_USER") or optional("USER") or "root",
            worker_id=optional("WH_WORKER_ID"),
            lease_id=optional("WH_LEASE_ID"),
            lease_token_file=Path(token_file) if token_file else None,
            storage_roots=optional("WH_STORAGE_ROOTS"),
            # Set (possibly empty) only for leases: report just the allocated GPUs.
            visible_gpus=env.get("WH_VISIBLE_GPUS"),
            proxy=optional("WH_PROXY"),
        )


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
    }
    if config.lease_id:
        report["lease_id"] = config.lease_id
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


class TelemetrySampler:
    """Holds the state needed between samples (CPU ticks, GPU inventory)."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.gpus: list[dict[str, Any]] = []
        self.cpu_ticks = parse_proc_stat_cpu(Path("/proc/stat").read_text())
        time.sleep(0.5)

    def sample(self, worker_id: str) -> dict[str, Any]:
        ticks = parse_proc_stat_cpu(Path("/proc/stat").read_text())
        cpu = {
            "cores": usable_cpu_count(),
            "load1": parse_loadavg(Path("/proc/loadavg").read_text()),
            "used_percent": cpu_used_percent(self.cpu_ticks, ticks),
        }
        self.cpu_ticks = ticks
        self.gpus = filter_visible_gpus(collect_gpus(self.gpus), self.config.visible_gpus)
        return build_report(
            worker_id=worker_id,
            config=self.config,
            machine_hash=machine_id_hash(),
            boot_id=read_boot_id(),
            gpus=self.gpus,
            cpu=cpu,
            ram=parse_meminfo(Path("/proc/meminfo").read_text()),
            disk=disk_usage(self.config.wh_dir),
            storages=scan_storages(storage_roots(self.config.storage_roots)),
        )


def run(config: Config, stop: threading.Event) -> int:
    config.harness_dir.mkdir(parents=True, exist_ok=True)
    worker_id = config.worker_id or load_or_create_worker_id(config.worker_id_file)
    log.info("worker %s (%s) reporting to %s", worker_id, config.name, config.registration_url)
    sampler = TelemetrySampler(config)
    while not stop.is_set():
        interval = DEFAULT_HEARTBEAT_SECONDS
        try:
            response = post_report(config, sampler.sample(worker_id))
            interval = heartbeat_interval(response)
            if response.get("stop_requested") is True:
                log.info("orchestrator requested stop")
                config.stop_marker.write_text(f"{time.time()}\n")
                return 0
        except urllib.error.HTTPError as error:
            body = error.read().decode(errors="replace")[:500]
            log.warning("registration rejected: %s %s", error.code, body)
        except (OSError, ValueError) as error:
            log.warning("registration failed: %s", error)
        stop.wait(interval)
    return 0


def main() -> int:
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
