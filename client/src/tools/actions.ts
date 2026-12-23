/**
 * Core `wh_read` / `wh_dispatch` actions (CONTRACTS §10), host-independent.
 * `cluster_submit` is contributed by the Slurm slice through the registry hook.
 */
import type { WhApi } from "../api.ts";
import { ToolRegistry, type ActionSpec, type DispatchContext, type DispatchResult } from "../extension/registry.ts";
import { isThisMachine } from "../machine.ts";
import { followJobLogs } from "../sse.ts";
import { JOB_STATES, type InstallTokenRequest, type JobState } from "../types.ts";
import * as format from "./format.ts";
import type { JsonSchemaProperty } from "./schema.ts";

const p = {
  worker_id: { type: "string", description: "Worker ID (UUID)" },
  job_id: { type: "string", description: "Job ID" },
  name: { type: "string", minLength: 1, description: "Job, tunnel or lease name" },
  command: { type: "string", minLength: 1, description: "Shell command run by the job supervisor on the worker" },
  gpu_count: { type: "integer", minimum: 0, description: "GPUs requested; 0 starts immediately, >0 enters the worker's GPU FIFO" },
  cwd: { type: "string", description: "Working directory on the worker", "x-omp-path": false },
  expected_seconds: { type: "integer", minimum: 1, description: "Expected runtime in seconds (scheduling estimate only)" },
  priority: { type: "string", description: 'Priority metadata (default "normal"); never reorders the queue' },
  storages: {
    type: "array",
    items: { type: "string", minLength: 1 },
    description: "Required storage names for pool workers (only those /data/<name> mounts are bound into the job sandbox)",
  },
  enabled: { type: "boolean", description: "Whether the pool worker accepts and runs guest jobs (false drains running jobs)" },
  submission_key: { type: "string", minLength: 1, description: "Idempotency key: same key + same request replays the existing job" },
  state: { type: "string", enum: JOB_STATES, description: "Job state filter" },
  limit: { type: "integer", minimum: 1, maximum: 1000, description: "Maximum number of jobs" },
  tail: { type: "integer", minimum: 1, maximum: 10000, description: "Last N log lines (default 200)" },
  follow_seconds: { type: "integer", minimum: 1, maximum: 600, description: "Follow the log for up to N seconds (or until the job ends), then return its last `tail` lines" },
  reason: { type: "string", maxLength: 1000, description: "Reason recorded with the stop" },
  to_position: { type: "integer", minimum: 1, description: "Target one-based queue position" },
  preview_id: { type: "string", description: "Preview from preview_queue_move (expires after 60 s; on conflict re-preview, never blind-retry)" },
  remote_port: { type: "integer", minimum: 1, maximum: 65535, description: "Service port on the worker" },
  tunnel_id: { type: "string", description: "Tunnel ID" },
  notebook_id: { type: "string", description: "Notebook ID" },
  notebook_path: { type: "string", description: "Notebook file relative to cwd", "x-omp-path": false },
  kind: { type: "string", enum: ["persistent", "ephemeral"], description: "persistent personal worker, or one local ephemeral (lease) worker" },
  ttl_seconds: { type: "integer", minimum: 60, description: "Installer token validity in seconds" },
  walltime_seconds: { type: "integer", minimum: 60, description: "Ephemeral worker lifetime in seconds" },
  cpus: { type: "integer", minimum: 1, description: "CPU cores for the ephemeral worker" },
  memory_mb: { type: "integer", minimum: 1, description: "Memory for the ephemeral worker in MB" },
} satisfies Record<string, JsonSchemaProperty>;

const TUNNEL_ACCESS =
  "Each tunnel is served at its own origin (https://<label>.<tunnel domain>/). Agents call <origin>/<path> directly with `Authorization: Bearer <WH API key>`; humans use open_tunnel to get a browser login URL.";
const NOTEBOOK_ACCESS = `${TUNNEL_ACCESS} marimo additionally asks for its own password, marimo_token (without a header: append ?access_token=<marimo_token> to the URL).`;

type Params = Record<string, unknown>;

/** Validation already ran; these narrow the validated values for TypeScript. */
function str(params: Params, key: string): string | undefined {
  const value = params[key];
  return typeof value === "string" ? value : undefined;
}
function num(params: Params, key: string): number | undefined {
  const value = params[key];
  return typeof value === "number" ? value : undefined;
}
function bool(params: Params, key: string): boolean | undefined {
  const value = params[key];
  return typeof value === "boolean" ? value : undefined;
}
function strList(params: Params, key: string): string[] | undefined {
  const value = params[key];
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : undefined;
}
function need<T>(value: T | undefined, key: string): T {
  if (value === undefined) throw new Error(`missing required parameter ${key}`);
  return value;
}

function action(
  description: string,
  properties: Record<string, JsonSchemaProperty>,
  required: string[],
  run: (params: Params, context: DispatchContext) => Promise<DispatchResult>,
): ActionSpec {
  return { description, properties, required, run };
}

/** Follows the log, keeping only the last `tail` lines. */
async function collectLogs(api: WhApi, jobId: string, seconds: number, tail: number, outer?: AbortSignal): Promise<{ lines: string[]; truncated: boolean }> {
  const lines: string[] = [];
  let truncated = false;
  // Trim in batches so memory stays below 2 * tail without shifting on every line.
  const trim = () => {
    if (lines.length <= tail) return;
    lines.splice(0, lines.length - tail);
    truncated = true;
  };
  const timeout = AbortSignal.timeout(seconds * 1000);
  const signal = outer ? AbortSignal.any([outer, timeout]) : timeout;
  await followJobLogs(api, jobId, {
    signal,
    onLine: (line) => {
      lines.push(line);
      if (lines.length >= 2 * tail) trim();
    },
  });
  trim();
  return { lines, truncated };
}

/** Registers every core action; `localHash` labels this machine's personal worker. */
export function createToolRegistry(api: WhApi, localHash: string | null): ToolRegistry {
  const registry = new ToolRegistry();
  const read = (name: string, spec: ActionSpec) => registry.read.add(name, spec);
  const dispatch = (name: string, spec: ActionSpec) => registry.dispatch.add(name, spec);

  read("list_workers", action("Workers you can use, with kind, group, health, GPUs, CPU and RAM; `this machine` marks your local personal worker.", {}, [], async () => {
    const workers = await api.listWorkers();
    return { text: format.formatWorkers(workers, localHash), details: workers };
  }));
  read("get_worker", action("One worker with per-GPU, storage and lease detail.", { worker_id: p.worker_id }, ["worker_id"], async (params) => {
    const worker = await api.getWorker(need(str(params, "worker_id"), "worker_id"));
    return { text: format.formatWorkerDetail(worker, localHash), details: worker };
  }));
  read("list_storages", action("Storages required by your groups.", {}, [], async () => {
    const storages = await api.listStorages();
    return { text: format.formatStorages(storages), details: storages };
  }));
  read("list_jobs", action("Your jobs, optionally filtered.", { worker_id: p.worker_id, state: p.state, limit: p.limit }, [], async (params) => {
    const state = str(params, "state");
    const jobs = await api.listJobs({
      worker_id: str(params, "worker_id"),
      state: JOB_STATES.find((known): known is JobState => known === state),
      limit: num(params, "limit"),
    });
    return { text: format.formatJobs(jobs), details: jobs };
  }));
  read("get_job", action("One of your jobs including command and timestamps.", { job_id: p.job_id }, ["job_id"], async (params) => {
    const job = await api.getJob(need(str(params, "job_id"), "job_id"));
    return { text: format.formatJobDetail(job), details: job };
  }));
  read(
    "get_job_logs",
    action("Job output (untrusted workload data). With follow_seconds, streams instead.", { job_id: p.job_id, tail: p.tail, follow_seconds: p.follow_seconds }, ["job_id"], async (params, context) => {
      const jobId = need(str(params, "job_id"), "job_id");
      const follow = num(params, "follow_seconds");
      if (follow !== undefined) {
        const { lines, truncated } = await collectLogs(api, jobId, follow, num(params, "tail") ?? 200, context.signal);
        const text = `${truncated ? "(earlier lines truncated)\n" : ""}${lines.join("\n") || "(no log lines)"}`;
        return { text, details: { lines, streamed: true } };
      }
      const logs = await api.getJobLogs(jobId, num(params, "tail"));
      const text = `${logs.truncated ? "(earlier lines truncated)\n" : ""}${logs.lines.join("\n") || "(no log lines)"}`;
      return { text, details: logs };
    }),
  );
  read("get_queue", action("GPU queue of a worker, with ETAs and revision.", { worker_id: p.worker_id }, ["worker_id"], async (params) => {
    const board = await api.getQueue(need(str(params, "worker_id"), "worker_id"));
    return { text: format.formatQueue(board), details: board };
  }));
  read("list_leases", action("Your ephemeral-worker leases.", {}, [], async () => {
    const leases = await api.listLeases();
    return { text: format.formatLeases(leases), details: leases };
  }));
  read("list_tunnels", action(`Your tunnels. ${TUNNEL_ACCESS}`, {}, [], async () => {
    const tunnels = await api.listTunnels();
    return { text: format.formatTunnels(tunnels), details: tunnels };
  }));
  read("list_notebooks", action(`Your marimo notebooks with their origin and marimo_token. ${NOTEBOOK_ACCESS}`, {}, [], async () => {
    const notebooks = await api.listNotebooks();
    return { text: format.formatNotebooks(notebooks), details: notebooks };
  }));
  read("get_usage", action("GPU-seconds and CPU-job-seconds per user and per worker.", {}, [], async () => {
    const usage = await api.getUsage();
    return { text: format.formatUsage(usage), details: usage };
  }));

  dispatch(
    "run_job",
    action(
      "Start a job on a worker. gpu_count 0 starts immediately; >0 queues FIFO for GPUs. Pool workers require `storages` and run preemptible sandboxed jobs with no network access (must checkpoint to /data/<storage> on SIGTERM within 60 s). Events are delivered to this session.",
      {
        worker_id: p.worker_id,
        name: p.name,
        command: p.command,
        gpu_count: p.gpu_count,
        cwd: p.cwd,
        expected_seconds: p.expected_seconds,
        priority: p.priority,
        storages: p.storages,
        submission_key: p.submission_key,
      },
      ["worker_id", "name", "command"],
      async (params, context) => {
        const job = await api.createJob({
          worker_id: need(str(params, "worker_id"), "worker_id"),
          name: need(str(params, "name"), "name"),
          command: need(str(params, "command"), "command"),
          gpu_count: num(params, "gpu_count"),
          cwd: str(params, "cwd"),
          expected_seconds: num(params, "expected_seconds"),
          priority: str(params, "priority"),
          storages: strList(params, "storages"),
          submission_key: str(params, "submission_key"),
          recipient: context.recipient,
        });
        return { text: `Submitted: ${format.formatJob(job)}`, details: job };
      },
    ),
  );
  dispatch(
    "set_pool",
    action(
      "Enable or disable a pool worker (disabling preempts running/queued pool jobs with 60 s grace). Defaults to this machine's pool worker when worker_id is omitted.",
      {
        worker_id: p.worker_id,
        enabled: p.enabled,
      },
      ["enabled"],
      async (params) => {
        const enabled = need(bool(params, "enabled"), "enabled");
        let workerId = str(params, "worker_id");
        if (!workerId) {
          const workers = await api.listWorkers();
          const localPool = workers.find((w) => w.kind === "pool" && isThisMachine(w, localHash));
          if (!localPool) {
            throw new Error("no local pool worker found on this machine; pass worker_id explicitly");
          }
          workerId = localPool.id;
        }
        const updated = await api.setWorkerPool(workerId, enabled);
        return { text: `Pool ${enabled ? "enabled" : "disabled"}: ${format.formatWorkerLine(updated, localHash)}`, details: updated };
      },
    ),
  );
  dispatch("stop_job", action("Stop one of your jobs (TERM to the process tree, KILL after grace).", { job_id: p.job_id, reason: p.reason }, ["job_id"], async (params) => {
    const job = await api.stopJob(need(str(params, "job_id"), "job_id"), str(params, "reason"));
    return { text: `Stop requested: ${format.formatJob(job)}`, details: job };
  }));
  dispatch(
    "update_job",
    action("Edit name, expected_seconds or priority of your queued job.", { job_id: p.job_id, name: p.name, expected_seconds: p.expected_seconds, priority: p.priority }, ["job_id"], async (params) => {
      const job = await api.updateJob(need(str(params, "job_id"), "job_id"), {
        name: str(params, "name"),
        expected_seconds: num(params, "expected_seconds"),
        priority: str(params, "priority"),
      });
      return { text: `Updated: ${format.formatJob(job)}`, details: job };
    }),
  );
  dispatch(
    "preview_queue_move",
    action("Preview moving a queued job; shows the delay imposed on others. Commit with commit_queue_move within 60 s.", { worker_id: p.worker_id, job_id: p.job_id, to_position: p.to_position }, ["worker_id", "job_id", "to_position"], async (params) => {
      const preview = await api.previewQueueMove(need(str(params, "worker_id"), "worker_id"), {
        job_id: need(str(params, "job_id"), "job_id"),
        to_position: need(num(params, "to_position"), "to_position"),
      });
      return { text: `Preview ${preview.preview_id}:\n${JSON.stringify(preview, null, 2)}`, details: preview };
    }),
  );
  dispatch("commit_queue_move", action("Commit a queue-move preview you created.", { worker_id: p.worker_id, preview_id: p.preview_id }, ["worker_id", "preview_id"], async (params) => {
    const board = await api.commitQueueMove(need(str(params, "worker_id"), "worker_id"), need(str(params, "preview_id"), "preview_id"));
    return { text: format.formatQueue(board), details: board };
  }));
  dispatch("add_tunnel", action(`Expose an HTTP/WebSocket service port of a worker on its own isolated origin. ${TUNNEL_ACCESS}`, { worker_id: p.worker_id, remote_port: p.remote_port, name: p.name }, ["worker_id", "remote_port", "name"], async (params) => {
    const tunnel = await api.createTunnel({
      worker_id: need(str(params, "worker_id"), "worker_id"),
      remote_port: need(num(params, "remote_port"), "remote_port"),
      name: need(str(params, "name"), "name"),
    });
    return { text: `Tunnel created: ${format.formatTunnel(tunnel)}`, details: tunnel };
  }));
  dispatch("remove_tunnel", action("Delete one of your tunnels.", { tunnel_id: p.tunnel_id }, ["tunnel_id"], async (params) => {
    const id = need(str(params, "tunnel_id"), "tunnel_id");
    await api.deleteTunnel(id);
    return { text: `Tunnel ${id} removed.`, details: { id } };
  }));
  dispatch(
    "open_tunnel",
    action(
      "Create a one-time browser login URL (expires in 60 s) for one of your tunnels or notebooks. Give it to a human to open in a browser; do not fetch it yourself.",
      { tunnel_id: p.tunnel_id },
      ["tunnel_id"],
      async (params) => {
        const ticket = await api.createTunnelTicket(need(str(params, "tunnel_id"), "tunnel_id"));
        return { text: `Open in a browser within 60 s (one-time): ${ticket.url}`, details: ticket };
      },
    ),
  );
  dispatch("start_notebook", action(`Start marimo on a worker as a CPU job behind its own tunnel origin. ${NOTEBOOK_ACCESS}`, { worker_id: p.worker_id, cwd: p.cwd, notebook_path: p.notebook_path }, ["worker_id", "cwd"], async (params) => {
    const notebook = await api.createNotebook({
      worker_id: need(str(params, "worker_id"), "worker_id"),
      cwd: need(str(params, "cwd"), "cwd"),
      notebook_path: str(params, "notebook_path"),
    });
    return { text: `Notebook started: ${format.formatNotebook(notebook)}`, details: notebook };
  }));
  dispatch("stop_notebook", action("Stop one of your notebooks (job and tunnel).", { notebook_id: p.notebook_id }, ["notebook_id"], async (params) => {
    const id = need(str(params, "notebook_id"), "notebook_id");
    await api.deleteNotebook(id);
    return { text: `Notebook ${id} stopped.`, details: { id } };
  }));
  dispatch(
    "create_lease_install",
    action(
      "Create a one-line installer for your personal group: kind=persistent installs a personal worker; kind=ephemeral starts one local ephemeral worker for a lease (requires name, walltime_seconds; gpu_count defaults to 0).",
      {
        kind: p.kind,
        ttl_seconds: p.ttl_seconds,
        name: p.name,
        gpu_count: p.gpu_count,
        cpus: p.cpus,
        memory_mb: p.memory_mb,
        walltime_seconds: p.walltime_seconds,
      },
      ["kind"],
      async (params) => {
        const kind = need(str(params, "kind"), "kind") === "ephemeral" ? "ephemeral" : "persistent";
        const leaseKeys = ["name", "gpu_count", "cpus", "memory_mb", "walltime_seconds"].filter((key) => params[key] !== undefined);
        const request: InstallTokenRequest = { kind, ttl_seconds: num(params, "ttl_seconds") };
        if (kind === "persistent" && leaseKeys.length) throw new Error(`kind=persistent does not take lease parameters (${leaseKeys.join(", ")})`);
        if (kind === "ephemeral") {
          request.lease = {
            name: need(str(params, "name"), "name"),
            launcher: "local",
            gpu_count: num(params, "gpu_count") ?? 0,
            cpus: num(params, "cpus"),
            memory_mb: num(params, "memory_mb"),
            walltime_seconds: need(num(params, "walltime_seconds"), "walltime_seconds"),
          };
        }
        const token = await api.createPersonalInstallToken(request);
        return { text: format.formatInstallToken(token), details: token };
      },
    ),
  );

  registry.addCommand(
    "wh-pool",
    async (args) => {
      const mode = args.trim().toLowerCase();
      const workers = await api.listWorkers();
      const localPool = workers.find((w) => w.kind === "pool" && isThisMachine(w, localHash));
      if (!localPool) {
        return "No local pool worker found on this machine.";
      }
      if (!mode || mode === "status") {
        return format.formatWorkerLine(localPool, localHash);
      }
      if (mode === "on" || mode === "off") {
        const updated = await api.setWorkerPool(localPool.id, mode === "on");
        return `Pool ${mode}: ${format.formatWorkerLine(updated, localHash)}`;
      }
      return "Usage: /wh-pool [on|off|status]";
    },
    "Toggle or inspect this machine's preemptible pool worker (/wh-pool [on|off|status])",
  );

  return registry;
}

