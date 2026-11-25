/**
 * Wire DTOs of the control API (`/api/v1`), mirroring docs/CONTRACTS.md §4.
 * Timestamps are Unix seconds (float); IDs are UUID strings.
 */

export type WorkerKind = "personal" | "shared" | "ephemeral";
export type WorkerStatus = "online" | "offline" | "degraded";
export type GroupKind = "shared" | "personal" | "named";

export interface UserRef {
  id: string;
  username: string;
}

export interface GroupRef {
  id: string;
  name: string;
  kind: GroupKind;
}

export interface StorageView {
  id: string;
  name: string;
  description: string;
  marker: ".wh-storage";
}

export interface Gpu {
  index: number;
  uuid: string;
  name: string;
  memory_total_mb: number;
  memory_used_mb: number;
  utilization_percent: number;
  busy: boolean;
  allocated_job_id: string | null;
}

export interface WorkerStorage {
  storage_id: string;
  name: string;
  path: string;
  write_verified_at: number | null;
}

export interface WorkerView {
  id: string;
  name: string;
  kind: WorkerKind;
  group: GroupRef;
  status: WorkerStatus;
  health_reasons: string[];
  /** Present only for `personal` workers, and only to their owner. */
  machine_id_hash: string | null;
  gpus: Gpu[];
  cpu: { cores: number; load1: number; used_percent: number };
  ram: { total_gb: number; used_gb: number };
  storages: WorkerStorage[];
  missing_storages: StorageView[];
  lease: LeaseView | null;
  last_heartbeat: number | null;
}

export type JobState =
  | "queued"
  | "starting"
  | "running"
  | "stopping"
  | "finished"
  | "failed"
  | "stopped"
  | "lost"
  | "waiting_for_worker";

export const JOB_STATES: readonly JobState[] = [
  "queued",
  "starting",
  "running",
  "stopping",
  "finished",
  "failed",
  "stopped",
  "lost",
  "waiting_for_worker",
];

export interface JobCreate {
  worker_id: string;
  name: string;
  command: string;
  gpu_count?: number;
  cwd?: string;
  expected_seconds?: number;
  priority?: string;
  submission_key?: string;
  recipient?: string;
}

export interface JobUpdate {
  name?: string;
  expected_seconds?: number;
  priority?: string;
}

export interface JobView {
  id: string;
  worker_id: string;
  owner: UserRef;
  name: string;
  command: string;
  cwd: string | null;
  gpu_count: number;
  gpu_indices: number[];
  state: JobState;
  queue_position: number | null;
  priority: string;
  expected_seconds: number | null;
  submission_key: string | null;
  created_at: number;
  started_at: number | null;
  finished_at: number | null;
  exit_code: number | null;
  stop_reason: string | null;
  lease_id: string | null;
}

export interface JobLogs {
  lines: string[];
  truncated: boolean;
}

export interface QueueEntry {
  job_id: string;
  position: number;
  owner: { username: string };
  name: string;
  gpu_count: number;
  expected_seconds: number | null;
  eta_start: number | null;
  state: JobState;
  mine: boolean;
}

export interface QueueBoard {
  worker_id: string;
  revision: number;
  entries: QueueEntry[];
}

/** CONTRACTS names `QueuePreview` without fixing its fields; only `preview_id` is relied upon. */
export interface QueuePreview {
  preview_id: string;
  [field: string]: unknown;
}

/** CONTRACTS fixes only the two top-level lists (gpu_seconds, cpu_job_seconds per row). */
export interface UsageReport {
  per_user: Record<string, unknown>[];
  per_worker: Record<string, unknown>[];
}

export type LeaseState =
  | "reserved"
  | "submitted"
  | "pending"
  | "starting"
  | "ready"
  | "ending"
  | "ended"
  | "failed"
  | "cancelled";

export interface LeaseSpec {
  name: string;
  launcher: "slurm" | "local";
  gpu_count: number;
  cpus?: number;
  memory_mb?: number;
  walltime_seconds: number;
  slurm?: { cluster: string; partition: string; account?: string; qos?: string };
}

export interface LeaseInitialJob {
  name: string;
  command: string;
  gpu_count: number;
  cwd?: string;
  expected_seconds?: number;
}

export interface LeaseCreate {
  request_id: string;
  /** sha256 hex of the client-generated lease token. */
  token_hash: string;
  spec: LeaseSpec;
  initial_job?: LeaseInitialJob;
}

export interface LeaseView {
  id: string;
  worker_id: string;
  owner: UserRef;
  spec: LeaseSpec;
  state: LeaseState;
  scheduler_job_id: string | null;
  reason: string | null;
  created_at: number;
  ready_at: number | null;
  finished_at: number | null;
  expires_at: number | null;
}

export interface LeaseGrant {
  lease: LeaseView;
  worker_id: string;
  authkey: string;
  tags: string[];
  /** Headscale URL (`WH_HEADSCALE_URL`) the ephemeral worker joins. */
  login_server: string;
  /** Base URL; the worker daemon POSTs `<base>/register`. */
  orchestrator_registration_url: string;
  initial_job_id?: string;
}

export interface LeaseObservation {
  state: LeaseState;
  scheduler_job_id?: string;
  reason?: string;
  observed_at: number;
}

export interface InstallTokenRequest {
  kind: "persistent" | "ephemeral";
  ttl_seconds?: number;
  lease?: LeaseSpec;
}

export interface InstallTokenView {
  token: string;
  command: string;
  expires_at: number;
  kind: "persistent" | "ephemeral";
  group_id: string;
}

export interface TunnelCreate {
  worker_id: string;
  remote_port: number;
  name: string;
}

export interface TunnelView {
  id: string;
  worker_id: string;
  remote_port: number;
  name: string;
  proxy_url: string;
  created_at: number;
}

export interface NotebookCreate {
  worker_id: string;
  cwd: string;
  notebook_path?: string;
}

export interface NotebookView {
  id: string;
  worker_id: string;
  job_id: string;
  tunnel_id: string;
  /** Includes the marimo token; returned only to the owner. */
  url: string;
  state: string;
}

export type EventType =
  | "job_started"
  | "job_finished"
  | "job_failed"
  | "job_stopped"
  | "job_lost"
  | "worker_ready"
  | "worker_degraded"
  | "lease_failed"
  | "lease_ended"
  | "checkpoint_requested";

export interface WhEvent {
  sequence: number;
  type: EventType;
  worker_id: string | null;
  job_id: string | null;
  lease_id: string | null;
  recipient: string | null;
  details: Record<string, unknown>;
  created_at: number;
}
