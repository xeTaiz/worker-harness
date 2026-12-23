import type { LeaseGrant, LeaseView, WorkerView } from "../../src/types.ts";
import { parseClusterProfiles, type ClusterProfile } from "../../src/slurm/profiles.ts";

export const STORAGE_ID = "6f0d3a52-6a1e-4c7e-9b0e-2f6a1d3c9e11";
export const ARCHIVE_ID = "0b7e1c44-1111-4d2e-8f00-aa55aa55aa55";

export function profileDocument(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    id: "ibex-gpu-a100", cluster: "ibex", description: "fixture", ssh_host: "ibex-login",
    storages: [
      { storage_id: STORAGE_ID, name: "research", shared_root: "/cluster/research" },
      { storage_id: ARCHIVE_ID, name: "archive", shared_root: "/cluster/archive" },
    ],
    sif_path: "/cluster/research/wh-worker.sif", runtime: "apptainer", runtime_setup: "module load apptainer/1.3.0",
    account: "acct", partition: "gpu", qos: "normal", compute_kind: "gpu", gpu_type: "a100", max_gpus: 4,
    max_walltime_seconds: 86400, warning_seconds: 300, termination_grace_seconds: 45, poll_seconds: 5,
    ...overrides,
  };
}

export function profile(overrides: Record<string, unknown> = {}): ClusterProfile {
  return parseClusterProfiles({ version: 1, clusters: [profileDocument(overrides)] })[0]!;
}

/** Inventory command output for one idle 4×A100 node in partition `gpu`. */
export const INVENTORY_OUTPUT = {
  sinfo: "NodeName=g1 Partition=gpu State=idle",
  nodes: "NodeName=g1 Partitions=gpu State=IDLE CPUEfctv=64 RealMemory=524288 Gres=gpu:a100:4 CfgTRES=cpu=64,mem=524288M,gres/gpu=4 CPUAlloc=0 AllocMem=0",
  partition: "PartitionName=gpu MaxTime=2-00:00:00 MaxCPUsPerNode=UNLIMITED MaxMemPerNode=UNLIMITED",
};

export function leaseView(overrides: Partial<LeaseView> = {}): LeaseView {
  return {
    id: "lease-1", worker_id: "worker-1", owner: { id: "u1", username: "alice" },
    spec: { name: "train", launcher: "slurm", gpu_count: 1, walltime_seconds: 3600 },
    state: "reserved", scheduler_job_id: null, reason: null, created_at: 1, ready_at: null, finished_at: null, expires_at: null,
    ...overrides,
  };
}

export function grant(overrides: Partial<LeaseGrant> = {}): LeaseGrant {
  return {
    lease: leaseView(), worker_id: "worker-1", hostname: "wh-ephemeral-0a1b2c3d", authkey: "hskey-ephemeral-1", tags: ["tag:wh-ephemeral"],
    login_server: "https://wh-hs.example", orchestrator_registration_url: "http://100.64.0.1:12888", initial_job_id: "job-1",
    ...overrides,
  };
}

export function personalWorker(storages: { storage_id: string; path: string }[], overrides: Partial<WorkerView> = {}): WorkerView {
  return {
    id: "pw-1", name: "laptop", hostname: "wh-personal-0a1b2c3d", kind: "personal", group: { id: "g", name: "personal-alice", kind: "personal" },
    status: "online", health_reasons: [], machine_id_hash: null, gpus: [], cpu: { cores: 8, load1: 0, used_percent: 0 },
    ram: { total_gb: 16, used_gb: 1 }, storages: storages.map((storage) => ({ ...storage, name: storage.storage_id, write_verified_at: null, path_ok: true, path_error: null })),
    missing_storages: [], lease: null, last_heartbeat: 1,
    ...overrides,
  };
}
