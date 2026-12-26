/**
 * Core `wh_read` / `wh_dispatch` actions (CONTRACTS §10), host-independent.
 * `cluster_submit` is contributed by the Slurm slice through the registry hook.
 */
import type { WhApi } from "../api.ts";
import { ToolRegistry, type ActionSpec, type DispatchContext, type DispatchResult } from "../extension/registry.ts";
import { noDirectConnectionHint, SessionForwards } from "../forward.ts";
import { isThisMachine } from "../machine.ts";
import { errorText } from "../ssh.ts";
import { followJobLogs } from "../sse.ts";
import { JOB_STATES, TERMINAL_JOB_STATES, type JobLogs, type JobMinimums, type JobState, type JobUpdate, type JobView } from "../types.ts";
import { resolveWorker } from "../workers.ts";
import * as format from "./format.ts";
import type { JsonSchemaProperty } from "./schema.ts";

const DEFAULT_TAIL = 200;
const MAX_TAIL = 10000;

const p = {
  op: { type: "string", enum: ["list", "add", "remove", "start", "stop"], description: "Operation of the tunnel (list, add, remove) or notebook (list, start, stop) action" },
  worker: { type: "string", minLength: 1, description: "Worker ID, name or hostname (case-insensitive)" },
  job_id: { type: "string", minLength: 1, description: "Job ID, or a unique prefix of at least 8 characters" },
  name: { type: "string", minLength: 1, description: "Job, tunnel or lease name" },
  command: { type: "string", minLength: 1, description: "Shell command run by the job supervisor on the worker" },
  gpu_count: { type: "integer", minimum: 0, description: "Number of GPUs, any cards, lowest free index first; 0 starts immediately, >0 enters the worker's GPU queue. Omit it when you set gpus" },
  gpus: {
    type: "array",
    items: { type: "integer", minimum: 0 },
    description: "Exact cards by the GPU index shown in `wh_read workers` with worker, e.g. [1] or [0, 1]; the first listed one is cuda:0. Use it on workers with different cards. For move, an empty list returns the job to any cards",
  },
  min_vram_gb: { type: "number", description: "Minimum VRAM per GPU in GB (> 0) that the job needs; only for jobs with GPUs. Information for other agents, enforces nothing" },
  min_ram_gb: { type: "number", description: "Minimum RAM in GB (> 0) that the job needs. Information for other agents, enforces nothing" },
  min_cpus: { type: "number", description: "Minimum CPU cores (> 0) that the job needs. Information for other agents, enforces nothing" },
  cwd: { type: "string", description: "Working directory on the worker", "x-omp-path": false },
  expected_seconds: { type: "integer", minimum: 1, description: "Expected runtime in seconds (scheduling estimate only)" },
  priority: { type: "string", description: 'Priority metadata (default "normal"); never reorders the queue' },
  storages: {
    type: "array",
    items: { type: "string", minLength: 1 },
    description: "Required storage names for pool workers (only those /data/<name> mounts are bound into the job sandbox)",
  },
  submission_key: { type: "string", minLength: 1, description: "Idempotency key: same key + same request replays the existing job" },
  notify: { type: "string", minLength: 1, description: "JavaScript regular expression; the first log line that matches is delivered to this session once (checks the first 10000 characters of a line)" },
  state: { type: "string", enum: JOB_STATES, description: "Job state filter" },
  limit: { type: "integer", minimum: 1, maximum: 1000, description: "Maximum number of jobs" },
  tail: { type: "integer", minimum: 1, maximum: MAX_TAIL, description: `Last N log lines (default ${DEFAULT_TAIL})` },
  after: { type: "integer", minimum: 0, description: "Read on from this byte offset (the next_offset of an earlier call); not together with tail" },
  follow_seconds: { type: "integer", minimum: 1, maximum: 600, description: "Follow the log for up to N seconds (or until the job ends), then return its last `tail` lines, or everything since `after`" },
  reason: { type: "string", maxLength: 1000, description: "Reason recorded with the stop" },
  to_position: { type: "integer", minimum: 1, description: "Target one-based queue position" },
  confirm: { type: "boolean", description: "true commits the move to to_position; otherwise it is only previewed" },
  remote_port: { type: "integer", minimum: 1, maximum: 65535, description: "Service port on the worker" },
  tunnel_id: { type: "string", minLength: 1, description: "Tunnel ID, local-<port>" },
  notebook_id: { type: "string", minLength: 1, description: "Notebook ID" },
  notebook_path: { type: "string", description: "Notebook file relative to cwd", "x-omp-path": false },
} satisfies Record<string, JsonSchemaProperty>;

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
function strList(params: Params, key: string): string[] | undefined {
  const value = params[key];
  return Array.isArray(value) ? value.filter((item): item is string => typeof item === "string") : undefined;
}
function numList(params: Params, key: string): number[] | undefined {
  const value = params[key];
  return Array.isArray(value) ? value.filter((item): item is number => typeof item === "number") : undefined;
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

interface Op {
  required: string[];
  optional?: string[];
  run: (params: Params, context: DispatchContext) => Promise<DispatchResult>;
}

/** An action whose `op` selects the operation; `op` is one shared property, so each action checks its own values. */
function opAction(name: string, description: string, properties: Record<string, JsonSchemaProperty>, ops: Record<string, Op>): ActionSpec {
  return action(description, { op: p.op, ...properties }, ["op"], async (params, context) => {
    const op = need(str(params, "op"), "op");
    if (!Object.hasOwn(ops, op)) throw new Error(`${name} does not support op=${op}; expected one of ${Object.keys(ops).join(", ")}`);
    const { required, optional = [], run } = ops[op];
    const missing = required.filter((key) => params[key] === undefined);
    if (missing.length) throw new Error(`${name} op=${op}: missing required parameter ${missing.join(", ")}`);
    const extra = Object.keys(params).filter((key) => key !== "op" && params[key] !== undefined && !required.includes(key) && !optional.includes(key));
    if (extra.length) throw new Error(`${name} op=${op} does not take ${extra.join(", ")}`);
    return run(params, context);
  });
}

async function addTunnel(api: WhApi, forwards: SessionForwards, params: Params, signal?: AbortSignal): Promise<DispatchResult> {
  const session = forwards.current;
  const worker = await resolveWorker(api, need(str(params, "worker"), "worker"));
  const remotePort = need(num(params, "remote_port"), "remote_port");
  const name = need(str(params, "name"), "name");
  try {
    const entry = await session.add(worker, remotePort, name, signal);
    const { url, localPort } = entry.forward;
    const state = entry.forward.downReason === null ? "Tunnel open" : "This tunnel exists already and is reconnecting";
    return {
      text: `${state}: ${format.formatForward(entry)}\nThe URL is valid only on the machine where this session runs, until the session ends. On another computer the user runs \`${format.tunnelCommand(worker.name, remotePort)}\` there. Devices without \`wh\`, such as phones, cannot open tunnels.`,
      details: { id: entry.id, name: entry.name, worker_id: worker.id, remote_port: remotePort, local_port: localPort, url, reconnecting: entry.forward.downReason },
    };
  } catch (error) {
    signal?.throwIfAborted();
    const hint = noDirectConnectionHint(error);
    if (hint === null) throw error;
    throw new Error(`No tunnel was opened. Reason: ${format.stripControl(errorText(error))}\n${hint}`, { cause: error });
  }
}

/** Follows the log, keeping only the last `tail` lines. */
async function collectLogs(api: WhApi, jobId: string, options: { seconds: number; tail: number; after?: number; signal?: AbortSignal }): Promise<JobLogs> {
  const { tail, after } = options;
  const lines: string[] = [];
  let truncated = false;
  // Trim in batches so memory stays below 2 * tail without shifting on every line.
  const trim = () => {
    if (lines.length <= tail) return;
    lines.splice(0, lines.length - tail);
    truncated = true;
  };
  const timeout = AbortSignal.timeout(options.seconds * 1000);
  const offset = await followJobLogs(api, jobId, {
    after,
    signal: options.signal ? AbortSignal.any([options.signal, timeout]) : timeout,
    onLine: (line) => {
      lines.push(line);
      if (lines.length >= 2 * tail) trim();
    },
  });
  trim();
  return { lines, truncated, next_offset: offset ?? 0 };
}

/** Checked before submitting: afterwards an error would look as if there were no job. */
function checkNotify(pattern: string, context: DispatchContext): void {
  try {
    new RegExp(pattern);
  } catch (error) {
    throw new Error(`notify is not a valid JavaScript regular expression: ${error instanceof Error ? error.message : String(error)}`);
  }
  if (!context.watchLog) throw new Error("notify is not available: this session receives no events");
}

/** Sets up how this session learns about the submitted job, and says so. The job exists already, so nothing here may fail. */
function announce(job: JobView, pattern: string | undefined, context: DispatchContext): string {
  if (TERMINAL_JOB_STATES[job.state]) return `This job has already ended${pattern === undefined ? "" : ", so notify has no effect"}. Read its output with wh_read logs.`;
  const lines: string[] = [];
  if (pattern !== undefined) {
    try {
      context.watchLog?.(job.id, pattern);
    } catch (error) {
      lines.push(`notify could not be set up: ${error instanceof Error ? error.message : String(error)}`);
    }
  }
  if (context.trackJob?.(job)) lines.push("Its end is reported by itself as the result of a background job, do not poll. Cancelling that background job does not stop the job.");
  else if (context.recipient) lines.push(`Its end is reported to this session by itself, do not poll. To block until then: \`wh wait ${format.shortId(job.id)}\` in your shell.`);
  else lines.push(`This session receives no events. Wait for its end with \`wh wait ${format.shortId(job.id)}\` in your shell, do not poll.`);
  return lines.join("\n");
}

const MINIMUMS_NOTE = "The minimums are your estimate for others who read the queue, they enforce nothing.";

function minimums(params: Params): { [K in keyof JobMinimums]?: number } {
  const values = { min_vram_gb: num(params, "min_vram_gb"), min_ram_gb: num(params, "min_ram_gb"), min_cpus: num(params, "min_cpus") };
  for (const [key, value] of Object.entries(values)) if (value !== undefined && value <= 0) throw new Error(`${key} must be > 0`);
  return values;
}

/** The API keeps the minimums optional; agents must state them for every job. */
function runNeeds(params: Params) {
  const gpus = numList(params, "gpus");
  const gpuCount = num(params, "gpu_count");
  if (gpus?.length === 0) throw new Error("gpus must name at least one card; omit it for any cards or for a job without GPUs");
  const usesGpus = gpus !== undefined || (gpuCount ?? 0) > 0;
  const declared = minimums(params);
  const required: (keyof JobMinimums)[] = usesGpus ? ["min_vram_gb", "min_ram_gb", "min_cpus"] : ["min_ram_gb", "min_cpus"];
  const missing = required.filter((key) => declared[key] === undefined);
  if (missing.length) throw new Error(`run: missing ${missing.join(", ")}. ${MINIMUMS_NOTE}`);
  if (!usesGpus && declared.min_vram_gb !== undefined) throw new Error("run: min_vram_gb is only for jobs with GPUs; set gpus or gpu_count, or omit it");
  return { gpu_count: gpuCount, gpus, ...declared };
}

/** Edits the given fields, then previews the move and, with `confirm`, commits it. */
async function moveJob(api: WhApi, params: Params): Promise<DispatchResult> {
  const jobId = need(str(params, "job_id"), "job_id");
  const toPosition = num(params, "to_position");
  const confirm = params.confirm === true;
  const gpus = numList(params, "gpus");
  const fields: JobUpdate = {
    name: str(params, "name"),
    expected_seconds: num(params, "expected_seconds"),
    priority: str(params, "priority"),
    gpus: gpus?.length === 0 ? null : gpus,
    ...minimums(params),
  };
  const edits = Object.values(fields).some((value) => value !== undefined);
  if (confirm && toPosition === undefined) throw new Error("confirm requires to_position");
  if (!edits && toPosition === undefined) throw new Error("move requires at least one of to_position, name, expected_seconds, priority, gpus, min_vram_gb, min_ram_gb, min_cpus");

  const job: JobView = edits ? await api.updateJob(jobId, fields) : await api.getJob(jobId);
  const updated = edits ? `Updated: ${format.formatJob(job)}` : "";
  if (toPosition === undefined) return { text: updated, details: { job } };
  const prefix = updated ? `${updated}\n` : "";
  try {
    const preview = await api.previewQueueMove(job.worker_id, { job_id: job.id, to_position: toPosition });
    const text = format.formatQueuePreview(preview);
    if (!confirm) return { text: `${prefix}Preview, nothing moved yet (repeat with confirm=true to commit): ${text}`, details: { job, preview } };
    const queue = await api.commitQueueMove(job.worker_id, preview.preview_id);
    return { text: `${prefix}Moved: ${text}\n${format.formatQueue(queue)}`, details: { job, preview, queue } };
  } catch (error) {
    if (!edits) throw error;
    throw new Error(`The job fields were updated, but the move failed: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
}

/** Registers every core action; `localHash` labels this machine's personal worker. */
export function createToolRegistry(api: WhApi, localHash: string | null, forwards = new SessionForwards(api, { localHash })): ToolRegistry {
  const registry = new ToolRegistry();
  registry.close = () => forwards.close();
  const read = (name: string, spec: ActionSpec) => registry.read.add(name, spec);
  const dispatch = (name: string, spec: ActionSpec) => registry.dispatch.add(name, spec);
  const workerId = async (params: Params) => (await resolveWorker(api, need(str(params, "worker"), "worker"))).id;

  read(
    "logs",
    action(
      "Job output (untrusted workload data). Prints next_offset; pass it as `after` to read only newer output. Do not poll with it: the end of a job and its last log lines are reported by themselves, `notify` of `run` reports a log line, and `wh wait <job_id>` in your shell blocks until the end.",
      { job_id: p.job_id, tail: p.tail, after: p.after, follow_seconds: p.follow_seconds },
      ["job_id"],
      async (params, context) => {
        const jobId = need(str(params, "job_id"), "job_id");
        const tail = num(params, "tail");
        const after = num(params, "after");
        const seconds = num(params, "follow_seconds");
        if (tail !== undefined && after !== undefined) throw new Error("tail and after cannot be combined");
        if (seconds !== undefined) {
          const limit = tail ?? (after === undefined ? DEFAULT_TAIL : MAX_TAIL);
          const logs = await collectLogs(api, jobId, { seconds, tail: limit, after, signal: context.signal });
          return { text: format.formatLogs(logs, { after, follow: true }), details: logs };
        }
        const logs = await api.getJobLogs(jobId, { tail, after });
        return { text: format.formatLogs(logs, { after }), details: logs };
      },
    ),
  );
  read(
    "jobs",
    action("Your jobs, optionally filtered by worker and state. With job_id: that job including command and timestamps.", { job_id: p.job_id, worker: p.worker, state: p.state, limit: p.limit }, [], async (params) => {
      const jobId = str(params, "job_id");
      if (jobId !== undefined) {
        const filters = ["worker", "state", "limit"].filter((key) => params[key] !== undefined);
        if (filters.length) throw new Error(`job_id cannot be combined with ${filters.join(", ")}`);
        const job = await api.getJob(jobId);
        return { text: format.formatJobDetail(job), details: job };
      }
      const state = str(params, "state");
      const jobs = await api.listJobs({
        worker_id: params.worker === undefined ? undefined : await workerId(params),
        state: JOB_STATES.find((known): known is JobState => known === state),
        limit: num(params, "limit"),
      });
      return { text: format.formatJobs(jobs), details: jobs };
    }),
  );
  read(
    "workers",
    action(
      "Workers you can use (kind, group, health, GPUs, CPU, RAM), your groups' storages and your leases; `this machine` marks your local personal worker. With worker: per-GPU, storage and lease detail plus its GPU queue with ETAs, target cards and declared minimums of every job.",
      { worker: p.worker },
      [],
      async (params) => {
        const ref = str(params, "worker");
        if (ref !== undefined) {
          const worker = await resolveWorker(api, ref);
          const queue = await api.getQueue(worker.id);
          return { text: `${format.formatWorkerDetail(worker, localHash)}\n${format.formatQueue(queue)}`, details: { worker, queue } };
        }
        const [workers, storages, leases] = await Promise.all([api.listWorkers(), api.listStorages(), api.listLeases()]);
        const text = [
          `Workers:\n${format.formatWorkers(workers, localHash)}`,
          `Storages:\n${format.formatStorages(storages)}`,
          `Leases:\n${format.formatLeases(leases)}`,
        ].join("\n\n");
        return { text, details: { workers, storages, leases } };
      },
    ),
  );

  dispatch(
    "run",
    action(
      "Start a job on a worker. Without GPUs it starts immediately, with GPUs it enters the worker's queue. `gpu_count` means any cards, lowest free index first. `gpus` picks exact cards by the index shown in `wh_read workers` with worker, and the first listed one is cuda:0; use it on workers with different cards. Queued jobs for different cards can pass each other. Always state min_ram_gb and min_cpus, and min_vram_gb (per GPU) for a job with GPUs: they are your estimate, shown in the queue as information for other agents, and enforce nothing. Pool workers require `storages` and run preemptible sandboxed jobs with no network access (must checkpoint to /data/<storage> on SIGTERM within 60 s). Do not poll afterwards: the end of the job is reported to this session by itself, with exit code and last log lines. Set `notify` to be told about a log line, for example the first epoch or an error. `wh wait <job_id>...` in your shell blocks until the jobs end and returns 0 only if all of them succeeded. `uv` caches are local. Virtual environments cannot live on /data, set UV_PROJECT_ENVIRONMENT to a local path.",
      {
        worker: p.worker,
        name: p.name,
        command: p.command,
        gpu_count: p.gpu_count,
        gpus: p.gpus,
        min_vram_gb: p.min_vram_gb,
        min_ram_gb: p.min_ram_gb,
        min_cpus: p.min_cpus,
        cwd: p.cwd,
        expected_seconds: p.expected_seconds,
        priority: p.priority,
        storages: p.storages,
        submission_key: p.submission_key,
        notify: p.notify,
      },
      ["worker", "name", "command"],
      async (params, context) => {
        const pattern = str(params, "notify");
        if (pattern !== undefined) checkNotify(pattern, context);
        const needs = runNeeds(params);
        const job = await api.createJob({
          worker_id: await workerId(params),
          name: need(str(params, "name"), "name"),
          command: need(str(params, "command"), "command"),
          ...needs,
          cwd: str(params, "cwd"),
          expected_seconds: num(params, "expected_seconds"),
          priority: str(params, "priority"),
          storages: strList(params, "storages"),
          submission_key: str(params, "submission_key"),
          recipient: context.recipient,
        });
        return { text: `Submitted: ${format.formatJob(job)}\n${announce(job, pattern, context)}`, details: job };
      },
    ),
  );
  dispatch("stop", action("Stop one of your jobs (TERM to the process tree, KILL after grace).", { job_id: p.job_id, reason: p.reason }, ["job_id"], async (params) => {
    const job = await api.stopJob(need(str(params, "job_id"), "job_id"), str(params, "reason"));
    return { text: `Stop requested: ${format.formatJob(job)}`, details: job };
  }));
  dispatch(
    "move",
    action(
      "Change your own job: edit name, expected_seconds, priority, gpus, min_vram_gb, min_ram_gb or min_cpus, and/or move it to to_position in the queue. `gpus` works only while the job is queued: new target cards move it to the end of the queue, and an empty list returns it to any cards. With to_position, the edit runs first. A move is only previewed (shows the delay imposed on others) unless confirm is true.",
      {
        job_id: p.job_id,
        to_position: p.to_position,
        confirm: p.confirm,
        name: p.name,
        expected_seconds: p.expected_seconds,
        priority: p.priority,
        gpus: p.gpus,
        min_vram_gb: p.min_vram_gb,
        min_ram_gb: p.min_ram_gb,
        min_cpus: p.min_cpus,
      },
      ["job_id"],
      (params) => moveJob(api, params),
    ),
  );
  dispatch(
    "tunnel",
    opAction(
      "tunnel",
      "Reach a service port of a worker. op=list; op=add (worker, remote_port, name): a direct connection at http://127.0.0.1:<port>, without login, for any TCP protocol, ending with the session (ID local-<port>). When no direct connection is possible, the call fails with the reason, there is no other path. op=remove (tunnel_id). The URL is valid only on the machine where this session runs. On another computer the user runs `wh tunnel <worker> <port>` there, which keeps the port open until Ctrl-C. Devices without `wh`, such as phones, cannot open tunnels.",
      { worker: p.worker, remote_port: p.remote_port, name: p.name, tunnel_id: p.tunnel_id },
      {
        list: {
          required: [],
          run: async () => {
            const local = forwards.current.list();
            const details = local.map(({ id, name, forward, lost }) => ({ id, name, worker_id: forward.worker.id, remote_port: forward.remotePort, local_port: forward.localPort, url: forward.url, reconnecting: lost === null ? forward.downReason : null, lost }));
            return { text: format.formatForwards(local), details };
          },
        },
        add: {
          required: ["worker", "remote_port", "name"],
          run: (params, context) => addTunnel(api, forwards, params, context.signal),
        },
        remove: {
          required: ["tunnel_id"],
          run: async (params) => {
            const id = need(str(params, "tunnel_id"), "tunnel_id");
            if (!(await forwards.current.remove(id))) throw new Error(`This session has no tunnel ${id}. Tunnel IDs have the form local-<port>, op=list shows them.`);
            return { text: `Tunnel ${id} removed.`, details: { id } };
          },
        },
      },
    ),
  );
  dispatch(
    "notebook",
    opAction(
      "notebook",
      `marimo notebooks, each a CPU job. op=list; op=start (worker, cwd, optional notebook_path); op=stop (notebook_id): ends the job. ${format.NOTEBOOK_ACCESS}`,
      { worker: p.worker, cwd: p.cwd, notebook_path: p.notebook_path, notebook_id: p.notebook_id },
      {
        list: {
          required: [],
          run: async () => {
            const notebooks = await api.listNotebooks();
            return { text: format.formatNotebooks(notebooks), details: notebooks };
          },
        },
        start: {
          required: ["worker", "cwd"],
          optional: ["notebook_path"],
          run: async (params) => {
            const worker = await resolveWorker(api, need(str(params, "worker"), "worker"));
            const notebook = await api.createNotebook({
              worker_id: worker.id,
              cwd: need(str(params, "cwd"), "cwd"),
              notebook_path: str(params, "notebook_path"),
            });
            return { text: `Notebook started: ${format.formatNotebooks([notebook], worker.name)}`, details: notebook };
          },
        },
        stop: {
          required: ["notebook_id"],
          run: async (params) => {
            const id = need(str(params, "notebook_id"), "notebook_id");
            await api.deleteNotebook(id);
            return { text: `Notebook ${id} stopped.`, details: { id } };
          },
        },
      },
    ),
  );

  registry.addCommand("wh-usage", async () => format.formatUsage(await api.getUsage()), "Show GPU-seconds and CPU-job-seconds per user and per worker");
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
