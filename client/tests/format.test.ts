import { describe, expect, test } from "bun:test";
import { formatQueue, formatStorages, formatWorkerDetail, formatWorkers } from "../src/tools/format.ts";
import { board, worker } from "./fixtures.ts";

describe("worker telemetry", () => {
  test("a reserved worker without any heartbeat renders 'no data yet' instead of throwing", () => {
    const pending = worker({ id: "w-2", name: "lease gpu", gpus: [], cpu: null, ram: null, last_heartbeat: null, status: "offline" });
    const text = formatWorkers([worker(), pending], null);
    expect(text.split("\n")).toHaveLength(2);
    expect(text).toContain("CPU no data yet, RAM no data yet");
    expect(text).not.toContain("null");
    expect(formatWorkerDetail(pending, null)).toContain("last heartbeat: no data yet");
  });

  test("null members inside cpu/ram/GPU telemetry are rendered as unavailable", () => {
    const partial = worker({
      cpu: { cores: null, load1: null, used_percent: null },
      ram: { total_gb: null, used_gb: null },
      gpus: [{ index: 0, uuid: null, name: null, memory_total_mb: null, memory_used_mb: null, utilization_percent: null, busy: null, allocated_job_id: null, usable: null }],
    });
    const text = formatWorkerDetail(partial, null);
    expect(text).toContain("CPU no data yet, RAM no data yet");
    expect(text).toContain("GPU 0 unknown model: memory no data yet, util no data yet, activity unknown");
    expect(text).not.toContain("null");
  });

  test("hostname is shown next to the display name", () => {
    expect(formatWorkers([worker()], null)).toContain("host=wh-shared-0a1b2c3d");
  });
});

describe("GPU eligibility follows the server's usable flag", () => {
  const gpu = { uuid: "GPU", name: "A100", memory_total_mb: 40000, memory_used_mb: 0, utilization_percent: 0 };

  test("unknown activity (busy null) is never counted free", () => {
    const w = worker({
      gpus: [
        { ...gpu, index: 0, busy: null, allocated_job_id: null, usable: false },
        { ...gpu, index: 1, busy: false, allocated_job_id: null, usable: true },
        { ...gpu, index: 2, busy: true, allocated_job_id: null, usable: false },
        { ...gpu, index: 3, busy: false, allocated_job_id: "j-9", usable: false },
      ],
    });
    expect(formatWorkers([w], null)).toContain("1/4 GPUs free (A100)");
    const detail = formatWorkerDetail(w, null);
    expect(detail).toContain("GPU 0 A100: 0/40000 MB, 0% util, activity unknown");
    expect(detail).toContain("GPU 1 A100: 0/40000 MB, 0% util, free");
    expect(detail).toContain("GPU 2 A100: 0/40000 MB, 0% util, busy");
    expect(detail).toContain("GPU 3 A100: 0/40000 MB, 0% util, job=j-9");
  });

  test("a GPU the server marks not usable is not free even if busy=false", () => {
    const w = worker({ gpus: [{ ...gpu, index: 0, busy: false, allocated_job_id: null, usable: false }] });
    expect(formatWorkers([w], null)).toContain("0/1 GPUs free");
  });
});

test("active queue entries render 'active' rather than a null position", () => {
  const base = { job_id: "j", position: 1, owner: { username: "alice" }, name: "train", gpu_count: 1, expected_seconds: 600, eta_start: null, state: "queued" as const, mine: true };
  const text = formatQueue(board({ entries: [{ ...base, job_id: "j-run", position: null, state: "running" }, { ...base, job_id: "j-q" }] }));
  expect(text).toContain("  active train job=j-run running");
  expect(text).toContain("  1. train job=j-q queued");
  expect(text).not.toContain("null");
});

describe("storage paths", () => {
  test("a storage at a non-canonical path is flagged on its own line", () => {
    const w = worker({
      storages: [
        { storage_id: "s-1", name: "ibex_c2324", path: "/data/ibex-c2324", write_verified_at: null, path_ok: false, path_error: "storage ibex_c2324 at /data/ibex-c2324, expected /data/ibex_c2324" },
        { storage_id: "s-2", name: "data", path: "/data/data", write_verified_at: null, path_ok: true, path_error: null },
      ],
    });
    const lines = formatWorkerDetail(w, null).split("\n");
    expect(lines).toContain("  storage ibex_c2324 at /data/ibex-c2324 (write not verified) — WRONG PATH: storage ibex_c2324 at /data/ibex-c2324, expected /data/ibex_c2324");
    expect(lines).toContain("  storage data at /data/data (write not verified)");
  });

  test("storages list their container path", () => {
    expect(formatStorages([{ id: "s-1", name: "data", description: "lab share", container_path: "/data/data", marker: ".wh-storage" }])).toBe(
      "data id=s-1 at /data/data: lab share",
    );
  });
});

describe("container environment", () => {
  test("local disks, cache, overlay and home folders render in the detail", () => {
    const w = worker({
      local_volumes: [
        { name: "nvme", path: "/local/nvme", total_gb: 1800, free_gb: 1200.4 },
        { name: "scratch", path: "/local/scratch", total_gb: null, free_gb: null },
      ],
      cache_path: "/data/datawaha/.wh-cache/gpu1",
      overlay: { kind: "image", size_mb: 20480, free_mb: 19456 },
      home_mounts: ["Work", "Data"],
    });
    const lines = formatWorkerDetail(w, null).split("\n");
    expect(lines).toContain("  local disk nvme at /local/nvme (1200/1800 GB free)");
    expect(lines).toContain("  local disk scratch at /local/scratch (free space no data yet)");
    expect(lines).toContain("  ~/.cache -> /data/datawaha/.wh-cache/gpu1");
    expect(lines).toContain("  rootfs: persistent overlay image (19.0 GB free of 20.0 GB)");
    expect(lines).toContain("  home folders: ~/Work, ~/Data");
  });

  test("tmpfs overlay is flagged as temporary; absent fields render nothing", () => {
    const tmpfs = formatWorkerDetail(worker({ overlay: { kind: "tmpfs", size_mb: null, free_mb: null } }), null);
    expect(tmpfs).toContain("  rootfs: temporary overlay (system changes lost on restart)");
    const old = formatWorkerDetail(worker({}), null);
    for (const absent of ["local disk", "~/.cache", "rootfs", "home folders", "null", "undefined"]) expect(old).not.toContain(absent);
  });
});
