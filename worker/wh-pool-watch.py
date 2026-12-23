#!/usr/bin/env python3
"""Host-side activity watcher for Worker Harness pool workers.

Runs on the host inside the same systemd cgroup as ``wh-worker-pool.service``,
samples host GPU/CPU/RAM activity outside the pool cgroup, tracks cgroup memory
limits and OOM kills, and atomically writes ``pool-host.json`` so the container
daemon and runner can read it at ``/var/lib/wh/pool-host.json``.

Python >= 3.9, stdlib only.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Sequence

log = logging.getLogger("wh-pool-watch")

SAMPLE_INTERVAL_SECONDS = 5.0
RESUME_IDLE_SECONDS = float(os.environ.get("WH_POOL_RESUME_IDLE_SECONDS", "900"))

# Activity trigger thresholds (G1-G6)
BASELINE_IGNORE_MB = 1024
NEW_COMPUTE_TRIGGER_MB = 256
OWNER_PROCESS_TRIGGER_MB = 2048
OWNER_SM_TRIGGER_PERCENT = 30.0
OWNER_SM_SUSTAIN_SECONDS = 30.0
FREE_VRAM_MIN_MB = 1024
OWNER_CPU_TRIGGER_PERCENT = 25.0
OWNER_CPU_SUSTAIN_SECONDS = 60.0
FREE_RAM_MIN_FRACTION = 0.15

CGROUP_ROOT = Path("/sys/fs/cgroup")


def read_pid_cgroup(pid: int | str = "self", proc_root: Path = Path("/proc"), cgroup_root: Path = CGROUP_ROOT) -> tuple[str, Path]:
    """Return ``(relative_cgroup_path, cgroup_dir)`` for cgroup v2 of ``pid`` (default ``self``)."""
    proc_cgroup = proc_root / str(pid) / "cgroup"
    text = proc_cgroup.read_text()
    for line in text.splitlines():
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0":
            rel = parts[2].strip()
            return rel, cgroup_root / rel.lstrip("/")
    raise RuntimeError(f"cgroup v2 entry not found in {proc_cgroup}")


def read_self_cgroup(proc_cgroup: Path = Path("/proc/self/cgroup"), cgroup_root: Path = CGROUP_ROOT) -> tuple[str, Path]:
    """Return ``(relative_cgroup_path, cgroup_dir)`` for cgroup v2."""
    text = proc_cgroup.read_text()
    for line in text.splitlines():
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0":
            rel = parts[2].strip()
            return rel, cgroup_root / rel.lstrip("/")
    raise RuntimeError(f"cgroup v2 entry not found in {proc_cgroup}")


def pid_in_cgroup(pid: int, cgroup_rel: str, proc_root: Path = Path("/proc")) -> bool:
    """Return True when ``pid`` belongs to ``cgroup_rel`` (or a descendant cgroup)."""
    if not cgroup_rel or cgroup_rel == "/":
        return False
    try:
        text = (proc_root / str(pid) / "cgroup").read_text()
    except OSError:
        return False
    norm = cgroup_rel.rstrip("/")
    for line in text.splitlines():
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0":
            pid_rel = parts[2].strip().rstrip("/")
            return pid_rel == norm or pid_rel.startswith(norm + "/")
    return False


def _parse_mib(text: str | None) -> int:
    if not text:
        return 0
    parts = text.strip().split()
    if len(parts) != 2:
        return 0
    amount = float(parts[0])
    scale = {"KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0}.get(parts[1], 0.0)
    return max(0, int(amount * scale))


def parse_nvidia_xml(xml_bytes: bytes) -> list[dict[str, Any]]:
    """Extract per-GPU memory and process entries from ``nvidia-smi -q -x``."""
    root = ET.fromstring(xml_bytes)
    gpus: list[dict[str, Any]] = []
    for node in root.findall("gpu"):
        uuid = (node.findtext("uuid") or "").strip()
        index_text = (node.findtext("index") or node.findtext("minor_number") or "0").strip()
        try:
            index = int(index_text)
        except ValueError:
            index = len(gpus)
        free_mb = _parse_mib(node.findtext("fb_memory_usage/free"))
        total_mb = _parse_mib(node.findtext("fb_memory_usage/total"))
        procs: list[dict[str, Any]] = []
        proc_node = node.find("processes")
        if proc_node is not None:
            for item in proc_node.findall("process_info"):
                try:
                    pid = int((item.findtext("pid") or "0").strip())
                except ValueError:
                    continue
                if pid <= 0:
                    continue
                ptype = (item.findtext("type") or "").strip()
                used_mb = _parse_mib(item.findtext("used_memory"))
                procs.append({"pid": pid, "type": ptype, "used_mb": used_mb})
        gpus.append({
            "index": index,
            "uuid": uuid,
            "free_mb": free_mb,
            "total_mb": total_mb,
            "processes": procs,
        })
    return gpus


def parse_pmon(output: bytes) -> dict[int, float]:
    """Parse ``nvidia-smi pmon -c 1 -s u`` -> ``{pid: sm_percent}``."""
    result: dict[int, float] = {}
    for line in output.decode(errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        cols = line.split()
        if len(cols) < 4:
            continue
        try:
            pid = int(cols[1])
            sm = float(cols[3]) if cols[3] != "-" else 0.0
        except ValueError:
            continue
        if pid > 0:
            result[pid] = max(result.get(pid, 0.0), sm)
    return result


def read_cgroup_limits(cgroup_dir: Path) -> tuple[int | None, int]:
    """Return ``(memory_limit_mb, oom_kill_count)`` from cgroup v2 files."""
    limit_mb: int | None = None
    try:
        raw = (cgroup_dir / "memory.max").read_text().strip()
        if raw and raw != "max":
            limit_mb = int(raw) // (1024 * 1024)
    except (OSError, ValueError):
        pass
    oom_kills = 0
    try:
        for line in (cgroup_dir / "memory.events").read_text().splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] == "oom_kill":
                oom_kills = int(parts[1])
                break
    except (OSError, ValueError):
        pass
    return limit_mb, oom_kills


def read_host_cpu_ticks(proc_stat: Path = Path("/proc/stat")) -> tuple[int, int]:
    """Return ``(busy_ticks, total_ticks)`` from ``/proc/stat``."""
    line = proc_stat.read_text().splitlines()[0]
    parts = [int(x) for x in line.split()[1:]]
    idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
    total = sum(parts)
    return total - idle, total


def read_cgroup_cpu_usec(cgroup_dir: Path) -> int:
    try:
        for line in (cgroup_dir / "cpu.stat").read_text().splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] == "usage_usec":
                return int(parts[1])
    except (OSError, ValueError):
        pass
    return 0


def read_mem_available_fraction(proc_meminfo: Path = Path("/proc/meminfo")) -> float | None:
    total = avail = 0
    try:
        for line in proc_meminfo.read_text().splitlines():
            if line.startswith("MemTotal:"):
                total = int(line.split()[1])
            elif line.startswith("MemAvailable:"):
                avail = int(line.split()[1])
    except (OSError, ValueError, IndexError):
        return None
    if total <= 0:
        return None
    return avail / total


@dataclass
class ActivityTracker:
    """Evaluates G1-G6 activity rules and 15-minute idle hysteresis."""

    cgroup_rel: str
    resume_idle_seconds: float = RESUME_IDLE_SECONDS
    is_pool_pid: Callable[[int, str], bool] = pid_in_cgroup
    baseline_pids: set[int] = field(default_factory=set)
    owner_active: bool = False
    owner_active_reason: str | None = None
    last_trigger_at: float | None = None
    sm_high_since: float | None = None
    cpu_high_since: float | None = None

    def record_baseline(self, gpus: Sequence[dict[str, Any]]) -> None:
        """Record pre-existing small (< 1 GiB) processes at startup (G1)."""
        pids: set[int] = set()
        for gpu in gpus:
            for proc in gpu.get("processes", []):
                pid = int(proc["pid"])
                if not self.is_pool_pid(pid, self.cgroup_rel) and proc.get("used_mb", 0) < BASELINE_IGNORE_MB:
                    pids.add(pid)
        self.baseline_pids = pids

    def evaluate_gpu(
        self, now: float, gpus: Sequence[dict[str, Any]], pmon: dict[int, float]
    ) -> tuple[bool, str | None, list[str]]:
        """Evaluate G1-G5; return ``(triggered, reason, pool_gpu_uuids)``."""
        pool_gpu_uuids: list[str] = []
        triggered = False
        reason: str | None = None
        any_owner_sm_high = False

        for gpu in gpus:
            uuid = gpu.get("uuid") or ""
            gpu_has_pool = False
            gpu_has_owner = False
            for proc in gpu.get("processes", []):
                pid = int(proc["pid"])
                used_mb = int(proc.get("used_mb", 0))
                ptype = str(proc.get("type", ""))
                if self.is_pool_pid(pid, self.cgroup_rel):
                    gpu_has_pool = True
                    continue
                # G3: any owner process >= 2 GiB (even if in baseline or graphics)
                if used_mb >= OWNER_PROCESS_TRIGGER_MB and not triggered:
                    triggered = True
                    reason = f"owner_gpu_vram_{used_mb}mb"
                # G1: ignore baseline processes < 1 GiB (also do not count them as
                # active owner workload for G5, so a pool job filling VRAM on a
                # desktop GPU with Xorg/compositor does not self-preempt).
                if pid in self.baseline_pids and used_mb < BASELINE_IGNORE_MB:
                    continue
                gpu_has_owner = True
                # G2: new compute process >= 256 MiB
                if "C" in ptype and used_mb >= NEW_COMPUTE_TRIGGER_MB and not triggered:
                    triggered = True
                    reason = f"owner_gpu_compute_{used_mb}mb"

                # G4: owner SM >= 30% sustained for 30s
                if pmon.get(pid, 0.0) >= OWNER_SM_TRIGGER_PERCENT:
                    any_owner_sm_high = True
            if gpu_has_pool and uuid:
                pool_gpu_uuids.append(uuid)
            # G5: free VRAM < 1 GiB (when not solely due to pool jobs)
            free_mb = int(gpu.get("free_mb", FREE_VRAM_MIN_MB))
            if free_mb < FREE_VRAM_MIN_MB and (gpu_has_owner or not gpu_has_pool) and not triggered:
                triggered = True
                reason = f"low_free_vram_{free_mb}mb"

        if any_owner_sm_high:
            if self.sm_high_since is None:
                self.sm_high_since = now
            elif now - self.sm_high_since >= OWNER_SM_SUSTAIN_SECONDS and not triggered:
                triggered = True
                reason = "owner_gpu_sm_sustained"
        else:
            self.sm_high_since = None

        return triggered, reason, pool_gpu_uuids

    def evaluate_cpu_ram(
        self,
        now: float,
        *,
        host_busy_delta: int,
        host_total_delta: int,
        cgroup_cpu_usec_delta: int,
        elapsed_seconds: float,
        cpu_count: int,
        mem_avail_fraction: float | None,
    ) -> tuple[bool, str | None]:
        """Evaluate G6: owner CPU > 25% for 60s or host MemAvailable < 15%."""
        if mem_avail_fraction is not None and mem_avail_fraction < FREE_RAM_MIN_FRACTION:
            return True, f"low_host_ram_{int(mem_avail_fraction * 100)}pct"

        owner_cpu_pct = 0.0
        if host_total_delta > 0 and elapsed_seconds > 0 and cpu_count > 0:
            host_pct = 100.0 * host_busy_delta / host_total_delta
            pool_pct = 100.0 * (cgroup_cpu_usec_delta / 1_000_000.0) / (elapsed_seconds * cpu_count)
            owner_cpu_pct = max(0.0, host_pct - pool_pct)

        if owner_cpu_pct > OWNER_CPU_TRIGGER_PERCENT:
            if self.cpu_high_since is None:
                self.cpu_high_since = now
            elif now - self.cpu_high_since >= OWNER_CPU_SUSTAIN_SECONDS:
                return True, f"owner_cpu_{int(owner_cpu_pct)}pct"
        else:
            self.cpu_high_since = None
        return False, None

    def step(
        self,
        now: float,
        *,
        triggered: bool,
        reason: str | None,
        memory_limit_mb: int | None,
        oom_kill_count: int,
        pool_gpu_uuids: list[str],
    ) -> dict[str, Any]:
        """Apply 15-minute idle hysteresis and return the pool-host.json payload."""
        if triggered:
            self.owner_active = True
            self.owner_active_reason = reason or "owner_active"
            self.last_trigger_at = now
        elif self.owner_active:
            if self.last_trigger_at is None or (now - self.last_trigger_at) >= self.resume_idle_seconds:
                self.owner_active = False
                self.owner_active_reason = None
        return {
            "updated_at": now,
            "owner_active": self.owner_active,
            "owner_active_reason": self.owner_active_reason,
            "memory_limit_mb": memory_limit_mb,
            "oom_kill_count": oom_kill_count,
            "pool_gpu_uuids": pool_gpu_uuids,
        }


def _run_nvidia(args: Sequence[str]) -> bytes | None:
    try:
        return subprocess.run(
            ["nvidia-smi", *args],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=10,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return None


def write_atomic_json(path: Path, payload: dict[str, Any]) -> None:
    """The directory of `path` is mounted into the container, where a job could plant a
    link. So the file is written beside that directory and only renamed into it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent.with_name(f".{path.parent.name}.{path.name}.tmp")
    tmp.write_text(json.dumps(payload) + "\n")
    os.chmod(tmp, 0o644)
    try:
        os.replace(tmp, path)
    except IsADirectoryError:
        os.rename(path, path.with_name(f".{path.name}.{time.time_ns()}"))
        os.replace(tmp, path)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="[wh-pool-watch] %(asctime)s %(levelname)s %(message)s")
    args = list(sys.argv[1:] if argv is None else argv)
    instance_pid: int | None = None
    if len(args) == 3 and args[1] == "--instance-pid":
        out_path = Path(args[0])
        try:
            instance_pid = int(args[2])
        except ValueError:
            print("wh-pool-watch.py: --instance-pid must be an integer", file=sys.stderr)
            return 2
    elif len(args) == 1:
        out_path = Path(args[0])
    else:
        print("usage: wh-pool-watch.py <output-json-path> [--instance-pid PID]", file=sys.stderr)
        return 2

    stop = False

    def _handle(*_: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)

    try:
        unit_rel, cgroup_dir = read_self_cgroup()
        cgroup_rel = unit_rel
        if instance_pid is not None:
            inst_rel, inst_dir = read_pid_cgroup(instance_pid)
            norm_unit = unit_rel.rstrip("/")
            norm_inst = inst_rel.rstrip("/")
            if norm_unit and norm_inst != norm_unit and not norm_inst.startswith(norm_unit + "/"):
                log.error(
                    "pool container pid %d left unit cgroup (%s vs %s); MemoryMax and GPU attribution "
                    "would not apply (requires Apptainer >= 1.4 or --fakeroot)",
                    instance_pid, inst_rel, unit_rel,
                )
                return 3
            cgroup_rel, cgroup_dir = inst_rel, inst_dir
    except Exception as exc:
        log.warning("cannot resolve cgroup v2 (%s); falling back to root", exc)
        cgroup_rel, cgroup_dir = "", CGROUP_ROOT


    tracker = ActivityTracker(cgroup_rel=cgroup_rel)
    xml = _run_nvidia(["-q", "-x"])
    if xml:
        try:
            tracker.record_baseline(parse_nvidia_xml(xml))
        except Exception as exc:
            log.warning("baseline GPU parse failed: %s", exc)

    prev_busy, prev_total = read_host_cpu_ticks()
    prev_cg_usec = read_cgroup_cpu_usec(cgroup_dir)
    prev_time = time.time()
    cpu_count = os.cpu_count() or 1

    while not stop:
        now = time.time()
        elapsed = max(0.1, now - prev_time)

        gpus: list[dict[str, Any]] = []
        pmon: dict[int, float] = {}
        xml = _run_nvidia(["-q", "-x"])
        if xml:
            try:
                gpus = parse_nvidia_xml(xml)
            except Exception as exc:
                log.warning("nvidia-smi XML parse failed: %s", exc)
        pmon_raw = _run_nvidia(["pmon", "-c", "1", "-s", "u"])
        if pmon_raw:
            pmon = parse_pmon(pmon_raw)

        gpu_triggered, gpu_reason, pool_gpu_uuids = tracker.evaluate_gpu(now, gpus, pmon)

        busy, total = read_host_cpu_ticks()
        cg_usec = read_cgroup_cpu_usec(cgroup_dir)
        mem_avail = read_mem_available_fraction()
        cpu_triggered, cpu_reason = tracker.evaluate_cpu_ram(
            now,
            host_busy_delta=max(0, busy - prev_busy),
            host_total_delta=max(0, total - prev_total),
            cgroup_cpu_usec_delta=max(0, cg_usec - prev_cg_usec),
            elapsed_seconds=elapsed,
            cpu_count=cpu_count,
            mem_avail_fraction=mem_avail,
        )
        prev_busy, prev_total, prev_cg_usec, prev_time = busy, total, cg_usec, now

        triggered = gpu_triggered or cpu_triggered
        reason = gpu_reason if gpu_triggered else cpu_reason
        limit_mb, oom_kills = read_cgroup_limits(cgroup_dir)

        payload = tracker.step(
            now,
            triggered=triggered,
            reason=reason,
            memory_limit_mb=limit_mb,
            oom_kill_count=oom_kills,
            pool_gpu_uuids=pool_gpu_uuids,
        )
        try:
            write_atomic_json(out_path, payload)
        except OSError as exc:
            log.warning("failed writing %s: %s", out_path, exc)

        deadline = time.monotonic() + SAMPLE_INTERVAL_SECONDS
        while not stop and time.monotonic() < deadline:
            time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
