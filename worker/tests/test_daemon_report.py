from __future__ import annotations

import hashlib
import json
import os
import threading
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

PROC_STAT = "cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 100 0 50 800 50 0 0 0 0 0\nintr 1\n"
MEMINFO = "MemTotal:       16777216 kB\nMemFree:         1048576 kB\nMemAvailable:    4194304 kB\n"


def make_config(daemon, tmp_path: Path, **overrides):
    values = {
        "wh_dir": tmp_path / "wh",
        "registration_url": "http://127.0.0.1:1",
        "name": "gpu-box",
        "ssh_user": "alice",
        "worker_id": None,
        "lease_id": None,
        "lease_token_file": None,
        "storage_roots": None,
        "visible_gpus": None,
        "proxy": None,
    }
    values.update(overrides)
    return daemon.Config(**values)


# ── /proc parsing ────────────────────────────────────────────────────


def test_cpu_usage_from_two_proc_stat_samples(daemon):
    before = daemon.parse_proc_stat_cpu(PROC_STAT)
    after = daemon.parse_proc_stat_cpu("cpu  250 0 100 900 50 0 0 0 0 0\n")
    assert before == (150, 1000)
    # 200 busy ticks of 300 elapsed.
    assert daemon.cpu_used_percent(before, after) == pytest.approx(66.7)


def test_cpu_usage_without_elapsed_ticks_is_zero(daemon):
    sample = daemon.parse_proc_stat_cpu(PROC_STAT)
    assert daemon.cpu_used_percent(sample, sample) == 0.0


def test_proc_stat_without_aggregate_line_is_rejected(daemon):
    with pytest.raises(ValueError):
        daemon.parse_proc_stat_cpu("cpu0 1 2 3 4\n")


def test_meminfo_uses_available_memory(daemon):
    assert daemon.parse_meminfo(MEMINFO) == {"total_gb": 16.0, "used_gb": 12.0}


def test_loadavg_first_field(daemon):
    assert daemon.parse_loadavg("1.24 1.38 1.26 5/10251 12935\n") == 1.24


# ── identity ─────────────────────────────────────────────────────────


def test_machine_id_hash_prefers_bind_mounted_host_id(daemon, tmp_path):
    host = tmp_path / "wh-host-machine-id"
    container = tmp_path / "machine-id"
    host.write_text("abc123\n")
    container.write_text("container-id\n")
    expected = hashlib.sha256(b"abc123").hexdigest()
    assert daemon.machine_id_hash([str(host), str(container)]) == expected
    assert daemon.machine_id_hash([str(tmp_path / "missing"), str(container)]) == hashlib.sha256(b"container-id").hexdigest()
    assert daemon.machine_id_hash([str(tmp_path / "missing")]) is None


def test_worker_id_is_created_once_and_persisted(daemon, tmp_path):
    path = tmp_path / "wh" / "worker-id"
    first = daemon.load_or_create_worker_id(path)
    assert str(uuid.UUID(first)) == first
    assert daemon.load_or_create_worker_id(path) == first
    assert path.read_text().strip() == first
    assert sorted(p.name for p in path.parent.iterdir()) == ["worker-id"]


# ── storage markers ──────────────────────────────────────────────────


def test_storage_scan_reports_valid_markers_only(daemon, tmp_path):
    data = tmp_path / "data"
    marked = data / "datasets"
    other = data / "scratch"
    broken = data / "broken"
    for path in (marked, other, broken):
        path.mkdir(parents=True)
    storage_id = str(uuid.uuid4())
    (marked / ".wh-storage").write_text(f"{storage_id}\nfree text\n")
    (broken / ".wh-storage").write_text("not-a-uuid\n")
    (data / "loose-file").write_text("x")
    (data / "link").symlink_to(marked)

    roots = daemon.storage_roots(None, data)
    assert [root.name for root in roots] == ["broken", "datasets", "scratch"]
    assert daemon.scan_storages(roots) == [{"storage_id": storage_id, "path": str(marked)}]


def test_storage_roots_from_env_are_explicit(daemon, tmp_path):
    first, second = tmp_path / "a", tmp_path / "b"
    first.mkdir()
    second.mkdir()
    storage_id = str(uuid.uuid4())
    (second / ".wh-storage").write_text(storage_id)
    roots = daemon.storage_roots(f"{first}:{second}:", tmp_path / "unused")
    assert roots == [first, second]
    assert daemon.scan_storages(roots) == [{"storage_id": storage_id, "path": str(second)}]


def test_missing_data_dir_has_no_roots(daemon, tmp_path):
    assert daemon.storage_roots(None, tmp_path / "absent") == []


# ── report shape ─────────────────────────────────────────────────────


def test_report_matches_worker_report_contract(daemon, tmp_path):
    config = make_config(daemon, tmp_path, lease_id="lease-1", home_mounts=("Work",))
    report = daemon.build_report(
        worker_id="w-1", config=config, machine_hash="h", boot_id="b",
        gpus=[{"index": 0}], cpu={"cores": 8, "load1": 0.5, "used_percent": 3.0},
        ram={"total_gb": 16.0, "used_gb": 4.0}, disk={"total_gb": 100.0, "used_gb": 1.0},
        storages=[{"storage_id": "s", "path": "/data/x"}],
        local_volumes=[{"name": "scratch", "path": "/local/scratch", "total_gb": 2.0, "free_gb": 1.0}],
        cache_path="/data/x/.wh-cache/box",
        overlay={"kind": "image", "size_mb": 20480, "free_mb": 100},
    )
    assert report == {
        "worker_id": "w-1", "name": "gpu-box", "ssh_user": "alice",
        "harness_dir": str(tmp_path / "wh" / "harness"), "machine_id_hash": "h", "boot_id": "b",
        "daemon_version": daemon.DAEMON_VERSION, "gpus": [{"index": 0}],
        "cpu": {"cores": 8, "load1": 0.5, "used_percent": 3.0},
        "ram": {"total_gb": 16.0, "used_gb": 4.0}, "disk": {"total_gb": 100.0, "used_gb": 1.0},
        "storages": [{"storage_id": "s", "path": "/data/x"}], "lease_id": "lease-1",
        "local_volumes": [{"name": "scratch", "path": "/local/scratch", "total_gb": 2.0, "free_gb": 1.0}],
        "cache_path": "/data/x/.wh-cache/box", "home_mounts": ["Work"],
        "overlay": {"kind": "image", "size_mb": 20480, "free_mb": 100},
        "image_revision": None, "update_supported": False, "activity": None, "update_result": None,
    }

def test_persistent_report_has_no_lease_id(daemon, tmp_path):
    report = daemon.build_report(
        worker_id="w", config=make_config(daemon, tmp_path), machine_hash=None, boot_id="",
        gpus=[], cpu={}, ram={}, disk={}, storages=[],
    )
    assert "lease_id" not in report
    assert report["overlay"] == {"kind": "none", "size_mb": None, "free_mb": None}
    assert (report["local_volumes"], report["cache_path"], report["home_mounts"]) == ([], None, [])


def fake_statvfs(sizes):
    """statvfs stand-in: path → (total bytes, available bytes); unknown paths raise."""
    def statvfs(path):
        if path not in sizes:
            raise FileNotFoundError(path)
        total, free = sizes[path]
        return os.statvfs_result((4096, 4096, total // 4096, free // 4096, free // 4096, 0, 0, 0, 0, 255))
    return statvfs


def test_local_volumes_from_statvfs_skip_missing(daemon):
    gib = 1024 ** 3
    statvfs = fake_statvfs({"/local/scratch": (100 * gib, 40 * gib)})
    assert daemon.local_volumes(["scratch", "gone"], statvfs) == [
        {"name": "scratch", "path": "/local/scratch", "total_gb": 100.0, "free_gb": 40.0},
    ]


def test_overlay_status_reports_root_free_space(daemon):
    statvfs = fake_statvfs({"/": (20 * 1024 ** 3, 512 * 1024 ** 2)})
    assert daemon.overlay_status("image", "20480", statvfs) == {"kind": "image", "size_mb": 20480, "free_mb": 512}
    assert daemon.overlay_status("dir", "", statvfs) == {"kind": "dir", "size_mb": None, "free_mb": 512}
    assert daemon.overlay_status(None, None, statvfs) == {"kind": "none", "size_mb": None, "free_mb": None}


def test_cache_path_only_for_links_into_data_or_local(daemon, tmp_path):
    assert daemon.cache_path(tmp_path) is None
    (tmp_path / ".cache").symlink_to("/data/share/.wh-cache/box")
    assert daemon.cache_path(tmp_path) == "/data/share/.wh-cache/box"
    (tmp_path / ".cache").unlink()
    (tmp_path / ".cache").symlink_to("/elsewhere/cache")
    assert daemon.cache_path(tmp_path) is None


def test_config_reads_launcher_isolation_env(daemon):
    config = daemon.Config.from_env({
        "WH_REGISTRATION_URL": "http://x", "WH_WORKER_NAME": "n", "HOME": "/home/alice",
        "WH_LOCAL_VOLUMES": "scratch,fast", "WH_HOME_MOUNTS": "Work", "WH_OVERLAY_KIND": "dir",
        "WH_OVERLAY_SIZE_MB": "",
    })
    assert config.local_volumes == ("scratch", "fast") and config.home_mounts == ("Work",)
    assert (config.overlay_kind, config.overlay_size_mb, config.home) == ("dir", None, Path("/home/alice"))


def test_lease_token_becomes_bearer_header(daemon, tmp_path):
    token = tmp_path / "lease.token"
    token.write_text("whl_secret\n")
    assert daemon.request_headers(token)["Authorization"] == "Bearer whl_secret"
    assert "Authorization" not in daemon.request_headers(None)


def test_empty_lease_token_is_an_error(daemon, tmp_path):
    token = tmp_path / "lease.token"
    token.write_text("\n")
    with pytest.raises(ValueError):
        daemon.request_headers(token)


@pytest.mark.parametrize(
    ("response", "expected"),
    [({}, 30), ({"heartbeat_seconds": 10}, 10), ({"heartbeat_seconds": 0}, 5),
     ({"heartbeat_seconds": 10_000}, 300), ({"heartbeat_seconds": "x"}, 30), ({"heartbeat_seconds": True}, 30)],
)
def test_heartbeat_interval_is_bounded(daemon, response, expected):
    assert daemon.heartbeat_interval(response) == expected


def test_config_requires_registration_url_and_name(daemon):
    with pytest.raises(ValueError):
        daemon.Config.from_env({"WH_WORKER_NAME": "x"})
    config = daemon.Config.from_env({
        "WH_REGISTRATION_URL": "http://o:12888", "WH_WORKER_NAME": "x", "WH_DIR": "/w",
        "WH_LEASE_TOKEN_FILE": "/etc/wh/lease.token", "WH_VISIBLE_GPUS": "",
    })
    assert config.lease_token_file == Path("/etc/wh/lease.token")
    assert config.visible_gpus == ""
    assert daemon.Config.from_env({"WH_REGISTRATION_URL": "u", "WH_WORKER_NAME": "x"}).visible_gpus is None


# ── heartbeat loop against a local orchestrator ──────────────────────


class FakeOrchestrator:
    def __init__(self, responses):
        self.requests = []
        self.responses = list(responses)
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.requests.append((self.path, dict(self.headers), json.loads(body)))
                status, payload = outer.responses.pop(0) if outer.responses else (200, {"stop_requested": True})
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

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def orchestrator():
    servers = []

    def start(*responses):
        server = FakeOrchestrator(responses)
        servers.append(server)
        return server

    yield start
    for server in servers:
        server.close()


@pytest.fixture
def quiet_hardware(daemon, monkeypatch):
    monkeypatch.setattr(daemon, "collect_gpus", lambda previous: [])
    monkeypatch.setattr(daemon, "machine_id_hash", lambda: "host-hash")


def run_in_thread(daemon, config):
    stop = threading.Event()
    result = {}
    thread = threading.Thread(target=lambda: result.setdefault("code", daemon.run(config, stop)), daemon=True)
    thread.start()
    return stop, thread, result


def test_stop_requested_exits_zero_and_leaves_marker(daemon, tmp_path, orchestrator, quiet_hardware, monkeypatch):
    server = orchestrator(
        (200, {"worker_id": "w", "heartbeat_seconds": 30, "stop_requested": False}),
        (403, {"detail": {"code": "UNKNOWN_NODE", "message": "no"}}),
        (200, {"worker_id": "w", "heartbeat_seconds": 30, "stop_requested": True}),
    )
    intervals = []
    real_interval = daemon.heartbeat_interval
    # Record the server-chosen interval but do not sleep it in the test.
    monkeypatch.setattr(daemon, "heartbeat_interval", lambda response: intervals.append(real_interval(response)) or 0)
    monkeypatch.setattr(daemon, "DEFAULT_HEARTBEAT_SECONDS", 0)
    config = make_config(daemon, tmp_path, registration_url=server.url + "/")
    stop, thread, result = run_in_thread(daemon, config)
    thread.join(timeout=30)
    stop.set()
    assert result["code"] == 0
    assert len(server.requests) == 3
    assert intervals == [30, 30]
    assert (tmp_path / "wh" / "stop-requested").exists()
    path, headers, body = server.requests[0]
    assert path == "/register"
    assert "Authorization" not in headers
    persisted = (tmp_path / "wh" / "worker-id").read_text().strip()
    assert all(request[2]["worker_id"] == persisted for request in server.requests)
    assert body["machine_id_hash"] == "host-hash"
    assert body["name"] == "gpu-box"


def test_lease_worker_sends_bearer_token_and_reserved_worker_id(daemon, tmp_path, orchestrator, quiet_hardware):
    token = tmp_path / "lease.token"
    token.write_text("whl_token\n")
    server = orchestrator((200, {"stop_requested": True}))
    config = make_config(
        daemon, tmp_path, registration_url=server.url, lease_id="L1",
        lease_token_file=token, worker_id="reserved-worker",
    )
    stop, thread, result = run_in_thread(daemon, config)
    thread.join(timeout=30)
    stop.set()
    assert result["code"] == 0
    (_, headers, body) = server.requests[0]
    assert headers["Authorization"] == "Bearer whl_token"
    assert body["worker_id"] == "reserved-worker"
    assert body["lease_id"] == "L1"
    assert not (tmp_path / "wh" / "worker-id").exists()


def test_external_stop_ends_loop_without_stop_marker(daemon, tmp_path, orchestrator, quiet_hardware):
    server = orchestrator((200, {"heartbeat_seconds": 300, "stop_requested": False}))
    config = make_config(daemon, tmp_path, registration_url=server.url)
    stop, thread, result = run_in_thread(daemon, config)
    for _ in range(200):
        if server.requests:
            break
        threading.Event().wait(0.05)
    stop.set()
    thread.join(timeout=10)
    assert result["code"] == 0
    assert not (tmp_path / "wh" / "stop-requested").exists()


def test_display_name_is_reported_and_hostname_is_the_fallback(daemon):
    base = {"WH_REGISTRATION_URL": "u", "WH_WORKER_NAME": "wh-shared-0a1b2c3d"}
    assert daemon.Config.from_env(base).name == "wh-shared-0a1b2c3d"
    assert daemon.Config.from_env({**base, "WH_DISPLAY_NAME": "GPU lab box"}).name == "GPU lab box"
    assert daemon.Config.from_env({**base, "WH_LEASE_GPU_COUNT": "2"}).gpu_count == 2
    with pytest.raises(ValueError):
        daemon.Config.from_env({**base, "WH_LEASE_GPU_COUNT": "two"})


def test_persistent_worker_uses_the_bundle_worker_id(daemon, tmp_path, orchestrator, quiet_hardware):
    server = orchestrator((200, {"stop_requested": True}))
    config = make_config(daemon, tmp_path, registration_url=server.url, worker_id="bundle-worker-id")
    stop, thread, result = run_in_thread(daemon, config)
    thread.join(timeout=30)
    stop.set()
    assert result["code"] == 0
    assert server.requests[0][2]["worker_id"] == "bundle-worker-id"
    assert not (tmp_path / "wh" / "worker-id").exists()


GPU_DOC = (
    '<?xml version="1.0" ?><nvidia_smi_log><attached_gpus>1</attached_gpus>'
    '<gpu id="00000000:41:00.0"><product_name>NVIDIA A100</product_name><uuid>GPU-phys3</uuid>'
    "<minor_number>3</minor_number><mig_mode><current_mig>Disabled</current_mig></mig_mode>"
    "<fb_memory_usage><total>40960 MiB</total><used>4 MiB</used></fb_memory_usage>"
    "<utilization><gpu_util>0 %</gpu_util></utilization><processes></processes></gpu></nvidia_smi_log>"
).encode()


@pytest.fixture
def one_allocated_gpu(daemon, monkeypatch):
    """The container of a Slurm allocation that holds only physical GPU 3."""
    monkeypatch.setattr(daemon, "collect_gpus", lambda previous: daemon.parse_nvidia_smi_xml(GPU_DOC))
    monkeypatch.setattr(daemon, "machine_id_hash", lambda: "host-hash")
    monkeypatch.setattr(daemon, "STARTUP_GPU_RETRY_SECONDS", 0)


def lease_config(daemon, tmp_path, server, **overrides):
    token = tmp_path / "lease.token"
    token.write_text("whl_token\n")
    return make_config(daemon, tmp_path, registration_url=server.url, lease_id="L1",
                       lease_token_file=token, worker_id="w1", **overrides)


def test_lease_reports_allocated_gpu_by_uuid_for_cuda_ordinal(daemon, tmp_path, orchestrator, one_allocated_gpu):
    server = orchestrator((200, {"stop_requested": True}))
    config = lease_config(daemon, tmp_path, server, visible_gpus="0", gpu_count=1)
    stop, thread, result = run_in_thread(daemon, config)
    thread.join(timeout=30)
    stop.set()
    assert result["code"] == 0
    body = server.requests[0][2]
    assert [(gpu["uuid"], gpu["index"]) for gpu in body["gpus"]] == [("GPU-phys3", 3)]
    assert "startup_error" not in body


@pytest.mark.parametrize(("visible", "gpu_count"), [("0", 2), ("1", 1), ("0", 0)])
def test_gpu_mismatch_refuses_readiness(daemon, tmp_path, orchestrator, one_allocated_gpu, visible, gpu_count):
    server = orchestrator((200, {"stop_requested": True}))
    config = lease_config(daemon, tmp_path, server, visible_gpus=visible, gpu_count=gpu_count)
    stop, thread, result = run_in_thread(daemon, config)
    thread.join(timeout=30)
    stop.set()
    assert result["code"] == daemon.STARTUP_ERROR_EXIT
    ((_, headers, body),) = server.requests
    assert headers["Authorization"] == "Bearer whl_token"
    assert body["startup_error"]
    assert body["gpus"] == []  # an unresolved allocation claims no GPU
    assert not (tmp_path / "wh" / "stop-requested").exists()
