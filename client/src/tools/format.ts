/** Human-readable renderings of API objects for agents (OMP and MCP). */
import { isThisMachine } from "../machine.ts";
import type {
  InstallTokenView,
  JobView,
  LeaseView,
  NotebookView,
  QueueBoard,
  StorageView,
  TunnelView,
  UsageReport,
  WorkerView,
} from "../types.ts";

function time(seconds: number | null): string {
  return seconds === null ? "-" : new Date(seconds * 1000).toISOString().replace(/\.\d+Z$/, "Z");
}

function duration(seconds: number | null): string {
  if (seconds === null) return "unknown";
  if (seconds < 120) return `${Math.round(seconds)}s`;
  if (seconds < 7200) return `${Math.round(seconds / 60)}m`;
  return `${(seconds / 3600).toFixed(1)}h`;
}

/** Tags a worker line with kind, group and, for the local personal worker, `this machine`. */
export function workerLabel(worker: WorkerView, localHash: string | null): string {
  const tags = [worker.kind, `group ${worker.group.name}`];
  if (isThisMachine(worker, localHash)) tags.push("this machine");
  return `${worker.name} [${tags.join(", ")}]`;
}

function gpuSummary(worker: WorkerView): string {
  if (worker.gpus.length === 0) return "no GPUs";
  const free = worker.gpus.filter((gpu) => !gpu.busy && gpu.allocated_job_id === null).length;
  const models = [...new Set(worker.gpus.map((gpu) => gpu.name))].join("/");
  return `${free}/${worker.gpus.length} GPUs free (${models})`;
}

export function formatWorkerLine(worker: WorkerView, localHash: string | null): string {
  const health = worker.health_reasons.length ? ` — ${worker.health_reasons.join("; ")}` : "";
  return (
    `${workerLabel(worker, localHash)} ${worker.status} id=${worker.id}: ${gpuSummary(worker)}, ` +
    `CPU ${worker.cpu.cores} cores ${worker.cpu.used_percent.toFixed(0)}% used (load1 ${worker.cpu.load1.toFixed(1)}), ` +
    `RAM ${worker.ram.used_gb.toFixed(0)}/${worker.ram.total_gb.toFixed(0)} GB${health}`
  );
}

export function formatWorkers(workers: WorkerView[], localHash: string | null): string {
  if (workers.length === 0) return "No visible workers.";
  return workers.map((worker) => formatWorkerLine(worker, localHash)).join("\n");
}

export function formatWorkerDetail(worker: WorkerView, localHash: string | null): string {
  const lines = [formatWorkerLine(worker, localHash), `last heartbeat: ${time(worker.last_heartbeat)}`];
  for (const gpu of worker.gpus) {
    const owner = gpu.allocated_job_id ? ` job=${gpu.allocated_job_id}` : "";
    lines.push(
      `  GPU ${gpu.index} ${gpu.name}: ${gpu.memory_used_mb}/${gpu.memory_total_mb} MB, ${gpu.utilization_percent}% util${gpu.busy ? ", busy" : ""}${owner}`,
    );
  }
  for (const storage of worker.storages) {
    const verified = storage.write_verified_at === null ? "write not verified" : `write verified ${time(storage.write_verified_at)}`;
    lines.push(`  storage ${storage.name} at ${storage.path} (${verified})`);
  }
  for (const storage of worker.missing_storages) lines.push(`  missing storage ${storage.name} (${storage.id})`);
  if (worker.lease) lines.push(`  lease ${worker.lease.id} ${worker.lease.state}, expires ${time(worker.lease.expires_at)}`);
  return lines.join("\n");
}

export function formatStorages(storages: StorageView[]): string {
  if (storages.length === 0) return "No storages in your groups.";
  return storages.map((storage) => `${storage.name} id=${storage.id}: ${storage.description}`).join("\n");
}

export function formatJob(job: JobView): string {
  const gpus = job.gpu_count > 0 ? ` gpus=${job.gpu_count}${job.gpu_indices.length ? `[${job.gpu_indices.join(",")}]` : ""}` : " cpu";
  const position = job.queue_position === null ? "" : ` queue#${job.queue_position}`;
  const exit = job.exit_code === null ? "" : ` exit=${job.exit_code}`;
  const stop = job.stop_reason ? ` stop_reason=${job.stop_reason}` : "";
  return `${job.name} id=${job.id} ${job.state}${position}${gpus} worker=${job.worker_id}${exit}${stop}`;
}

export function formatJobDetail(job: JobView): string {
  return [
    formatJob(job),
    `command: ${job.command}`,
    `cwd: ${job.cwd ?? "-"}  priority: ${job.priority}  expected: ${duration(job.expected_seconds)}`,
    `created ${time(job.created_at)}, started ${time(job.started_at)}, finished ${time(job.finished_at)}`,
  ].join("\n");
}

export function formatJobs(jobs: JobView[]): string {
  return jobs.length === 0 ? "No jobs." : jobs.map(formatJob).join("\n");
}

export function formatQueue(board: QueueBoard): string {
  if (board.entries.length === 0) return `Queue of worker ${board.worker_id} is empty (revision ${board.revision}).`;
  const lines = [`Queue of worker ${board.worker_id}, revision ${board.revision}:`];
  for (const entry of board.entries) {
    const mine = entry.mine ? " (mine)" : "";
    lines.push(
      `  ${entry.position}. ${entry.name} job=${entry.job_id} ${entry.state} by ${entry.owner.username}${mine}, ` +
        `${entry.gpu_count} GPU, expected ${duration(entry.expected_seconds)}, eta ${time(entry.eta_start)}`,
    );
  }
  return lines.join("\n");
}

export function formatLease(lease: LeaseView): string {
  const reason = lease.reason ? ` reason=${lease.reason}` : "";
  const scheduler = lease.scheduler_job_id ? ` scheduler_job=${lease.scheduler_job_id}` : "";
  return `${lease.spec.name} id=${lease.id} ${lease.state} via ${lease.spec.launcher} worker=${lease.worker_id}${scheduler}${reason}, expires ${time(lease.expires_at)}`;
}

export function formatLeases(leases: LeaseView[]): string {
  return leases.length === 0 ? "No leases." : leases.map(formatLease).join("\n");
}

export function formatTunnel(tunnel: TunnelView): string {
  return `${tunnel.name} id=${tunnel.id} worker=${tunnel.worker_id} port ${tunnel.remote_port} → ${tunnel.proxy_url} (requires your API key)`;
}

export function formatTunnels(tunnels: TunnelView[]): string {
  return tunnels.length === 0 ? "No tunnels." : tunnels.map(formatTunnel).join("\n");
}

export function formatNotebook(notebook: NotebookView): string {
  return `notebook id=${notebook.id} ${notebook.state} worker=${notebook.worker_id} job=${notebook.job_id} url=${notebook.url}`;
}

export function formatNotebooks(notebooks: NotebookView[]): string {
  return notebooks.length === 0 ? "No notebooks." : notebooks.map(formatNotebook).join("\n");
}

export function formatInstallToken(token: InstallTokenView): string {
  return `${token.kind} personal-worker installer (expires ${time(token.expires_at)}). Run on the target machine:\n${token.command}`;
}

function formatUsageRows(rows: Record<string, unknown>[]): string[] {
  return rows.map((row) => `  ${Object.entries(row).map(([key, value]) => `${key}=${String(value)}`).join(" ")}`);
}

export function formatUsage(usage: UsageReport): string {
  return ["Per user:", ...formatUsageRows(usage.per_user), "Per worker:", ...formatUsageRows(usage.per_worker)].join("\n");
}
