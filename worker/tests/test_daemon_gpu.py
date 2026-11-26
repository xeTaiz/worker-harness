from __future__ import annotations

import subprocess

import pytest

GPU_TEMPLATE = """
<gpu id="00000000:{bus}:00.0">
  <product_name>NVIDIA RTX 6000 Ada Generation</product_name>
  <uuid>GPU-{index}aaa</uuid>
  <minor_number>{index}</minor_number>
  <mig_mode><current_mig>N/A</current_mig><pending_mig>N/A</pending_mig></mig_mode>
  <fb_memory_usage><total>49140 MiB</total><used>{used}</used><free>0 MiB</free></fb_memory_usage>
  <utilization><gpu_util>{util}</gpu_util><memory_util>0 %</memory_util></utilization>
  <processes>{processes}</processes>
</gpu>
"""


def process(pid: int, kind: str, name: str, memory: str) -> str:
    return (
        f"<process_info><gpu_instance_id>N/A</gpu_instance_id><compute_instance_id>N/A</compute_instance_id>"
        f"<pid>{pid}</pid><type>{kind}</type><process_name>{name}</process_name>"
        f"<used_memory>{memory}</used_memory></process_info>"
    )


def gpu_xml(index: int = 0, used: str = "1060 MiB", util: str = "0 %", processes: str = "") -> str:
    return GPU_TEMPLATE.format(bus=f"{index:02X}", index=index, used=used, util=util, processes=processes)


def document(*gpus: str, attached: int | None = None) -> bytes:
    count = len(gpus) if attached is None else attached
    return (
        f'<?xml version="1.0" ?><nvidia_smi_log><driver_version>595.84</driver_version>'
        f"<attached_gpus>{count}</attached_gpus>{''.join(gpus)}</nvidia_smi_log>"
    ).encode()


def test_idle_gpu_reports_activity_and_capacity(daemon):
    (gpu,) = daemon.parse_nvidia_smi_xml(document(gpu_xml()))
    assert gpu == {
        "index": 0, "uuid": "GPU-0aaa", "name": "NVIDIA RTX 6000 Ada Generation",
        "memory_total_mb": 49140, "memory_used_mb": 1060, "utilization_percent": 0.0,
        "busy": False, "workload_process_count": 0, "display_only": False, "activity_valid": True,
    }


def test_graphics_only_display_server_is_display_only_and_not_busy(daemon):
    processes = process(2643, "G", "/usr/lib/xorg/Xorg", "523 MiB") + process(4000, "G", "/usr/bin/gnome-shell", "139 MiB")
    (gpu,) = daemon.parse_nvidia_smi_xml(document(gpu_xml(used="700 MiB", processes=processes)))
    assert gpu["display_only"] is True
    assert gpu["workload_process_count"] == 0
    assert gpu["busy"] is False
    assert gpu["activity_valid"] is True


def test_compute_process_is_workload(daemon):
    processes = process(2643, "G", "/usr/lib/xorg/Xorg", "523 MiB") + process(9000, "C", "/usr/bin/python3", "20000 MiB")
    (gpu,) = daemon.parse_nvidia_smi_xml(document(gpu_xml(used="20600 MiB", util="87 %", processes=processes)))
    assert gpu["display_only"] is False
    assert gpu["workload_process_count"] == 1
    assert gpu["busy"] is True
    assert gpu["utilization_percent"] == 87.0


def test_unnamed_graphics_processes_are_display_only(daemon):
    # Seen on a real workstation: from the worker's PID namespace nvidia-smi
    # shows host graphics contexts without names (523 MiB compositor included).
    processes = (process(2643, "G", "", "523 MiB") + process(2700, "G", "", "139 MiB")
                 + process(2800, "G", "", "17 MiB"))
    (gpu,) = daemon.parse_nvidia_smi_xml(document(gpu_xml(used="1060 MiB", processes=processes)))
    assert gpu["display_only"] is True
    assert gpu["workload_process_count"] == 0
    assert gpu["busy"] is False


def test_unnamed_compute_process_is_workload(daemon):
    (gpu,) = daemon.parse_nvidia_smi_xml(document(gpu_xml(used="600 MiB", processes=process(9000, "C", "", "40 MiB"))))
    assert gpu["display_only"] is False
    assert gpu["workload_process_count"] == 1


def test_mixed_context_counts_as_compute(daemon):
    (gpu,) = daemon.parse_nvidia_smi_xml(document(gpu_xml(used="2600 MiB", processes=process(9100, "C+G", "", "2000 MiB"))))
    assert gpu["workload_process_count"] == 1
    assert gpu["busy"] is True


@pytest.mark.parametrize(
    "overrides",
    [
        {"util": "N/A"},
        {"used": "[Insufficient Permissions]"},
        {"processes": "N/A"},
        {"util": "140 %"},
    ],
)
def test_unknown_activity_fails_closed(daemon, overrides):
    (gpu,) = daemon.parse_nvidia_smi_xml(document(gpu_xml(**overrides)))
    assert gpu["activity_valid"] is False
    assert gpu["display_only"] is False
    for field in ("memory_used_mb", "utilization_percent", "busy", "workload_process_count"):
        assert gpu[field] is None
    assert gpu["uuid"] == "GPU-0aaa"


def test_enabled_mig_fails_closed(daemon):
    xml = gpu_xml().replace("<current_mig>N/A</current_mig>", "<current_mig>Enabled</current_mig>")
    (gpu,) = daemon.parse_nvidia_smi_xml(document(xml))
    assert gpu["activity_valid"] is False


def test_truncated_inventory_fails_closed_for_every_gpu(daemon):
    gpus = daemon.parse_nvidia_smi_xml(document(gpu_xml(0), gpu_xml(1), attached=3))
    assert [gpu["index"] for gpu in gpus] == [0, 1]
    assert all(gpu["activity_valid"] is False for gpu in gpus)


def test_duplicate_uuid_fails_closed(daemon):
    gpus = daemon.parse_nvidia_smi_xml(document(gpu_xml(0), gpu_xml(0).replace("<minor_number>0", "<minor_number>1")))
    assert all(gpu["activity_valid"] is False for gpu in gpus)


@pytest.mark.parametrize("payload", [b"not xml", b"<other/>"])
def test_unusable_document_raises(daemon, payload):
    with pytest.raises(ValueError):
        daemon.parse_nvidia_smi_xml(payload)


def test_failing_query_keeps_inventory_but_invalidates_activity(daemon):
    previous = daemon.parse_nvidia_smi_xml(document(gpu_xml(0), gpu_xml(1)))

    def failing(argv):
        raise subprocess.CalledProcessError(15, argv)

    gpus = daemon.collect_gpus(previous, run=failing)
    assert [gpu["uuid"] for gpu in gpus] == ["GPU-0aaa", "GPU-1aaa"]
    assert all(gpu["activity_valid"] is False and gpu["busy"] is None for gpu in gpus)
    assert previous[0]["activity_valid"] is True


def test_missing_nvidia_smi_means_no_gpus(daemon):
    def missing(argv):
        raise FileNotFoundError(argv[0])

    assert daemon.collect_gpus([], run=missing) == []


def test_malformed_output_after_success_fails_closed(daemon):
    previous = daemon.parse_nvidia_smi_xml(document(gpu_xml()))
    gpus = daemon.collect_gpus(previous, run=lambda argv: b"<truncated")
    assert len(gpus) == 1 and gpus[0]["activity_valid"] is False


# ── lease allocation: CUDA mask → physical GPUs by UUID ──────────────


def test_constrained_allocation_ordinal_maps_to_physical_gpu(daemon):
    # Inside an allocation of physical GPU 3 only, CUDA ordinal 0 is that GPU
    # (nvidia-smi still reports its minor number 3).
    gpus = daemon.parse_nvidia_smi_xml(document(gpu_xml(3)))
    assert daemon.resolve_visible_gpus(gpus, "0") == ["GPU-3aaa"]
    (gpu,) = daemon.allocated_gpus(gpus, ["GPU-3aaa"])
    assert gpu["index"] == 3 and gpu["uuid"] == "GPU-3aaa"


@pytest.mark.parametrize(
    ("visible", "expected"),
    [("", []), ("1", ["GPU-1aaa"]), ("GPU-2aaa,0", ["GPU-2aaa", "GPU-0aaa"]), ("2, 1", ["GPU-2aaa", "GPU-1aaa"])],
)
def test_mask_entries_resolve_to_uuids_in_mask_order(daemon, visible, expected):
    gpus = daemon.parse_nvidia_smi_xml(document(gpu_xml(0), gpu_xml(1), gpu_xml(2)))
    assert daemon.resolve_visible_gpus(gpus, visible) == expected
    assert [gpu["uuid"] for gpu in daemon.allocated_gpus(gpus, expected)] == expected


@pytest.mark.parametrize("visible", ["3", "GPU-9zzz", "0,GPU-0aaa"])
def test_unresolvable_mask_is_an_error(daemon, visible):
    gpus = daemon.parse_nvidia_smi_xml(document(gpu_xml(0), gpu_xml(1), gpu_xml(2)))
    with pytest.raises(ValueError):
        daemon.resolve_visible_gpus(gpus, visible)


def test_unrestricted_worker_reports_every_gpu(daemon):
    gpus = daemon.parse_nvidia_smi_xml(document(gpu_xml(0), gpu_xml(1)))
    assert daemon.allocated_gpus(gpus, None) == gpus
