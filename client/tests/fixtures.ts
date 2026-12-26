/** Contract-shaped sample objects for tests. */
import type { JobView, LeaseView, QueueBoard, WorkerView } from "../src/types.ts";

export function worker(overrides: Partial<WorkerView> = {}): WorkerView {
  return {
    id: "w-1",
    name: "gpu-box",
    hostname: "wh-shared-0a1b2c3d",
    kind: "shared",
    group: { id: "g-shared", name: "shared", kind: "shared" },
    status: "online",
    health_reasons: [],
    machine_id_hash: null,
    gpus: [
      { index: 0, uuid: "GPU-0", name: "A100", memory_total_mb: 40000, memory_used_mb: 0, utilization_percent: 0, busy: false, allocated_job_id: null, usable: true },
    ],
    cpu: { cores: 16, load1: 0.5, used_percent: 3 },
    ram: { total_gb: 64, used_gb: 8 },
    storages: [],
    missing_storages: [],
    lease: null,
    last_heartbeat: 1_700_000_000,
    ...overrides,
  };
}

export function job(overrides: Partial<JobView> = {}): JobView {
  return {
    id: "j-1",
    worker_id: "w-1",
    owner: { id: "u-1", username: "alice" },
    name: "train",
    command: "python train.py",
    cwd: null,
    gpu_count: 1,
    gpus: null,
    min_vram_gb: null,
    min_ram_gb: null,
    min_cpus: null,
    gpu_indices: [],
    state: "queued",
    queue_position: 1,
    priority: "normal",
    expected_seconds: 600,
    submission_key: null,
    created_at: 1_700_000_000,
    started_at: null,
    finished_at: null,
    exit_code: null,
    stop_reason: null,
    lease_id: null,
    worker_offline_since: null,
    ...overrides,
  };
}

export function lease(overrides: Partial<LeaseView> = {}): LeaseView {
  return {
    id: "l-1",
    worker_id: "w-e",
    owner: { id: "u-1", username: "alice" },
    spec: { name: "eph", launcher: "local", gpu_count: 0, walltime_seconds: 3600 },
    state: "reserved",
    scheduler_job_id: null,
    reason: null,
    created_at: 1_700_000_000,
    ready_at: null,
    finished_at: null,
    expires_at: 1_700_003_600,
    ...overrides,
  };
}

export function board(overrides: Partial<QueueBoard> = {}): QueueBoard {
  return { worker_id: "w-1", revision: 3, entries: [], ...overrides };
}
