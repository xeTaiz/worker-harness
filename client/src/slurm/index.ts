import type { HarnessRegistry, JsonSchemaProperty } from "../extension/registry.ts";
import { SlurmClient, startSlurmPolling, type SlurmApi } from "./client.ts";
import type { ClusterSubmitRequest } from "./lease.ts";
import { runClusterAdd, type SetupApi } from "./setup.ts";
import type { SlurmTransport } from "./ssh.ts";
import type { Environment } from "./profiles.ts";

export type { CommandUI as SetupUI } from "../extension/registry.ts";
export type SlurmRegistrationApi = SlurmApi & SetupApi;

export interface SlurmRegistrationOptions {
  env?: Environment;
  transport?: SlurmTransport;
  /** Background squeue/sacct observation; disabled by tests and one-shot hosts. */
  poll?: boolean;
}

const SUBMIT_PROPERTIES: Record<string, JsonSchemaProperty> = {
  profile: { type: "string", description: "Cluster profile id from ~/.config/worker-harness/clusters.json (create with /cluster-add)" },
  name: { type: "string", minLength: 1, description: "Job, tunnel or lease name" },
  command: { type: "string", minLength: 1, description: "Shell command run by the job supervisor on the worker" },
  gpu_count: { type: "integer", minimum: 0, description: "GPUs requested; 0 starts immediately, >0 enters the worker's GPU FIFO" },
  walltime_seconds: { type: "integer", minimum: 60, description: "Ephemeral worker lifetime in seconds" },
  cpus: { type: "integer", minimum: 1, description: "CPUs for the ephemeral worker" },
  memory_mb: { type: "integer", minimum: 1, description: "Memory for the ephemeral worker in MB" },
  cwd: { type: "string", description: "Working directory on the worker" },
  expected_seconds: { type: "integer", minimum: 1, description: "Expected runtime in seconds (scheduling estimate only)" },
  submission_key: { type: "string", minLength: 1, description: "Idempotency key: same key + same request replays existing job" },
};

function submitRequest(params: Record<string, unknown>): { request: ClusterSubmitRequest; key?: string } {
  const text = (key: string) => typeof params[key] === "string" ? params[key] : undefined;
  const number = (key: string) => typeof params[key] === "number" ? params[key] : undefined;
  const profile = text("profile"), name = text("name"), command = text("command"), walltime = number("walltime_seconds");
  const missing = [["profile", profile], ["name", name], ["command", command], ["walltime_seconds", walltime]].filter(([, value]) => value === undefined).map(([key]) => key);
  if (missing.length) throw new Error(`cluster_submit requires ${missing.join(", ")}`);
  const request: ClusterSubmitRequest = { profile: profile!, name: name!, command: command!, gpu_count: number("gpu_count") ?? 0, walltime_seconds: walltime! };
  for (const key of ["cpus", "memory_mb", "expected_seconds"] as const) if (number(key) !== undefined) request[key] = number(key);
  if (text("cwd") !== undefined) request.cwd = text("cwd");
  return { request, key: text("submission_key") };
}

/** Slurm slice hook: `cluster_submit` on wh_dispatch, `/cluster-add` command, and the lease observer. */
export function registerSlurm(registry: HarnessRegistry, api: SlurmRegistrationApi, options: SlurmRegistrationOptions = {}): void {
  const client = new SlurmClient({ api, transport: options.transport, env: options.env });
  registry.addDispatchAction("cluster_submit", SUBMIT_PROPERTIES, async (params, context) => {
    const { request, key } = submitRequest(params);
    const result = await client.submit(request, key, context.signal);
    return {
      text: `Lease ${result.lease_id} (${result.state}) on ${request.profile}: worker ${result.worker_id}, Slurm job ${result.scheduler_job_id ?? "unknown yet"}, initial job ${result.initial_job_id ?? "none"}. Replay with submission_key=${result.request_id}.`,
      details: result,
    };
  }, "Reserve an ephemeral Slurm worker from a cluster profile and run command as its initial job; requires profile, name, command, walltime_seconds. Replays safely with submission_key.");
  registry.addCommand("cluster-add", (args, ui) => runClusterAdd(ui, args, { api, env: options.env, transport: options.transport }), "Add or resume a Slurm cluster profile for ephemeral Worker Harness workers");
  if (options.poll ?? true) startSlurmPolling(client);
}
