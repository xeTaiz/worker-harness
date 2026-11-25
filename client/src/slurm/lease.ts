import { createHash, randomBytes } from "node:crypto";
import { posix } from "node:path";
import type { LeaseCreate, LeaseGrant, LeaseObservation, LeaseState } from "../types.ts";
import type { ClusterProfile } from "./profiles.ts";
import type { RequestedResources } from "./resources.ts";
import { shellQuote, SlurmClientError } from "./ssh.ts";

/** The secret the ephemeral worker presents at registration; only its hash leaves this machine. */
export function createLeaseToken(): string {
  return randomBytes(32).toString("hex");
}

export function hashLeaseToken(token: string): string {
  return createHash("sha256").update(token, "utf8").digest("hex");
}

/** Validated `cluster_submit` input after defaults are applied. */
export interface ClusterSubmitRequest {
  profile: string;
  name: string;
  command: string;
  gpu_count: number;
  walltime_seconds: number;
  cpus?: number;
  memory_mb?: number;
  cwd?: string;
  expected_seconds?: number;
}

export function buildLeaseCreate(requestId: string, token: string, profile: ClusterProfile, request: ClusterSubmitRequest, resources: RequestedResources): LeaseCreate {
  return {
    request_id: requestId,
    token_hash: hashLeaseToken(token),
    spec: {
      name: request.name,
      launcher: "slurm",
      gpu_count: resources.gpu_count,
      cpus: resources.cpus,
      memory_mb: resources.memory_mb,
      walltime_seconds: resources.walltime_seconds,
      slurm: {
        cluster: profile.cluster,
        partition: profile.partition,
        ...(profile.account === undefined ? {} : { account: profile.account }),
        ...(profile.qos === undefined ? {} : { qos: profile.qos }),
      },
    },
    initial_job: {
      name: request.name,
      command: request.command,
      gpu_count: resources.gpu_count,
      ...(request.cwd === undefined ? {} : { cwd: request.cwd }),
      ...(request.expected_seconds === undefined ? {} : { expected_seconds: request.expected_seconds }),
    },
  };
}

const LEASE_ID = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

/** Server identities become path components and scheduler names; never trust their shape. */
export function assertGrantShape(grant: LeaseGrant): void {
  if (!LEASE_ID.test(grant.lease?.id ?? "") || !LEASE_ID.test(grant.worker_id ?? "")) throw new SlurmClientError("INVALID_LEASE_GRANT", "server returned an invalid lease or worker identity");
  if (typeof grant.authkey !== "string" || !grant.authkey || /[\u0000-\u001f\u007f]/.test(grant.authkey)) throw new SlurmClientError("INVALID_LEASE_GRANT", "server returned no usable Tailnet authkey");
  for (const url of [grant.login_server, grant.orchestrator_registration_url]) {
    let parsed: URL;
    try { parsed = new URL(url); } catch { throw new SlurmClientError("INVALID_LEASE_GRANT", "server returned an invalid login or registration URL"); }
    if (!["http:", "https:"].includes(parsed.protocol) || parsed.username || parsed.password) throw new SlurmClientError("INVALID_LEASE_GRANT", "server returned an invalid login or registration URL");
  }
}

/** Lease run directories live on the profile's first storage, visible to login and compute nodes. */
export function leaseRunDirectory(profile: ClusterProfile, leaseId: string): string {
  return posix.join(profile.storages[0]!.shared_root, ".wh-leases", leaseId);
}

export const RUN_FILES = {
  settings: "settings.json",
  token: "lease.token",
  authkey: "authkey",
  startScript: "start-wh.sh",
  allocationScript: "wh-allocation.sh",
  batch: "batch.sh",
  stdout: "batch.out",
  stderr: "batch.err",
} as const;

/** Lease settings consumed by `worker/slurm/wh-allocation.sh` (CONTRACTS §9). */
export interface LeaseSettings {
  version: 1;
  lease_id: string;
  worker_id: string;
  worker_name: string;
  registration_url: string;
  login_server: string;
  ts_tags: string[];
  authkey_file: string;
  lease_token_file: string;
  gpu_count: number;
  walltime_seconds: number;
  termination_grace_seconds: number;
  runtime: ClusterProfile["runtime"];
  storages: { name: string; host_path: string }[];
}

export function buildLeaseSettings(profile: ClusterProfile, grant: LeaseGrant, resources: RequestedResources, runDir: string): LeaseSettings {
  return {
    version: 1,
    lease_id: grant.lease.id,
    worker_id: grant.worker_id,
    worker_name: grant.lease.spec.name,
    registration_url: grant.orchestrator_registration_url,
    login_server: grant.login_server,
    ts_tags: grant.tags,
    authkey_file: posix.join(runDir, RUN_FILES.authkey),
    lease_token_file: posix.join(runDir, RUN_FILES.token),
    gpu_count: resources.gpu_count,
    walltime_seconds: resources.walltime_seconds,
    termination_grace_seconds: profile.termination_grace_seconds,
    runtime: profile.runtime,
    storages: profile.storages.map((storage) => ({ name: storage.name, host_path: storage.shared_root })),
  };
}

/** The batch step: trusted profile prelude, then the allocation wrapper owning signals and walltime. */
export function buildBatchScript(profile: ClusterProfile, runDir: string): string {
  return [
    "#!/bin/bash",
    "set -euo pipefail",
    "umask 077",
    ...(profile.runtime_setup ? [profile.runtime_setup] : []),
    `exec /bin/bash ${shellQuote(posix.join(runDir, RUN_FILES.allocationScript))} ${shellQuote(posix.join(runDir, RUN_FILES.startScript))} ${shellQuote(profile.sif_path)} ${shellQuote(posix.join(runDir, RUN_FILES.settings))}`,
    "",
  ].join("\n");
}

export interface RuntimeAssets { "start-wh.sh": string; "wh-allocation.sh": string }

/** Every file the login node writes into the lease run directory, by basename. */
export function buildStagingFiles(profile: ClusterProfile, grant: LeaseGrant, token: string, resources: RequestedResources, runDir: string, assets: RuntimeAssets): Record<string, string> {
  return {
    [RUN_FILES.settings]: JSON.stringify(buildLeaseSettings(profile, grant, resources, runDir), null, 2) + "\n",
    [RUN_FILES.token]: token,
    [RUN_FILES.authkey]: grant.authkey,
    [RUN_FILES.startScript]: assets["start-wh.sh"],
    [RUN_FILES.allocationScript]: assets["wh-allocation.sh"],
    [RUN_FILES.batch]: buildBatchScript(profile, runDir),
  };
}

/** Scheduler name and comment identify our allocation during recovery and polling. */
export const schedulerJobName = (leaseId: string): string => `wh-${leaseId}`;
export const schedulerComment = (leaseId: string): string => `wh:${leaseId}`;

export function sbatchArguments(profile: ClusterProfile, resources: RequestedResources, leaseId: string, runDir: string): string[] {
  return [
    "--parsable", "--no-requeue", "--export=NIL",
    ...resources.sbatch_flags,
    ...(profile.account === undefined ? [] : [`--account=${profile.account}`]),
    `--partition=${profile.partition}`,
    ...(profile.qos ? [`--qos=${profile.qos}`] : []),
    ...(profile.constraint ? [`--constraint=${profile.constraint}`] : []),
    `--job-name=${schedulerJobName(leaseId)}`,
    `--comment=${schedulerComment(leaseId)}`,
    `--output=${posix.join(runDir, RUN_FILES.stdout)}`,
    `--error=${posix.join(runDir, RUN_FILES.stderr)}`,
    ...(profile.warning_seconds > 0 ? [`--signal=B:USR1@${profile.warning_seconds}`] : []),
    posix.join(runDir, RUN_FILES.batch),
  ];
}

const PENDING = /^(PENDING|REQUEUED|REQUEUE_FED|REQUEUE_HOLD|RESV_DEL_HOLD|SUSPENDED|STOPPED)\b/;
const STARTING = /^(CONFIGURING|RUNNING|RESIZING|SIGNALING|STAGE_OUT|COMPLETING)\b/;
const FAILED = /^(FAILED|NODE_FAIL|OUT_OF_MEMORY|BOOT_FAIL|DEADLINE|PREEMPTED|REVOKED|SPECIAL_EXIT)\b/;

/**
 * Scheduler state → lease observation. `ready` comes only from registration, so a
 * running allocation is `starting`. Walltime expiry is a normal end of a lease.
 * Unknown states yield no observation rather than a guess.
 */
export function observationFromScheduler(state: string, reason: string, schedulerJobId: string, observedAt: number): LeaseObservation | undefined {
  const normalized = state.trim().toUpperCase();
  const detail = reason.trim() && !/^(None|\(null\))$/i.test(reason.trim()) ? reason.trim().slice(0, 1024) : undefined;
  let mapped: LeaseState;
  if (PENDING.test(normalized)) mapped = "pending";
  else if (STARTING.test(normalized)) mapped = "starting";
  else if (/^COMPLETED\b/.test(normalized)) mapped = "ended";
  else if (/^TIMEOUT\b/.test(normalized)) mapped = "ended";
  else if (/^CANCELLED\b/.test(normalized)) mapped = "cancelled";
  else if (FAILED.test(normalized)) mapped = "failed";
  else return undefined;
  const why = /^TIMEOUT\b/.test(normalized) ? "walltime reached" : mapped === "failed" || mapped === "cancelled" ? [normalized, detail].filter(Boolean).join(": ") : detail;
  return { state: mapped, scheduler_job_id: schedulerJobId, ...(why ? { reason: why } : {}), observed_at: observedAt };
}

export function isTerminalLeaseState(state: LeaseState): boolean {
  return state === "ended" || state === "failed" || state === "cancelled";
}

/** Only explicit policy/validation refusals prove that sbatch created no allocation. */
export function isDefiniteRefusal(exitCode: number, stderr: string): boolean {
  return exitCode >= 1 && /invalid (?:account|partition|qos|constraint|feature|time|node|generic resource)|requested (?:node configuration|time limit|partition configuration) is not available|job violates accounting[/]qos policy|access denied|permission denied/i.test(stderr);
}
