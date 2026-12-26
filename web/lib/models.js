// Pure data transforms from API shapes (CONTRACTS §4) to display rows.
import { formatDuration, relativeTime } from "./format.js";

const STOPPABLE_JOB_STATES = new Set(["queued", "starting", "running", "waiting_for_worker"]);
const TERMINAL_JOB_STATES = new Set(["finished", "failed", "stopped"]);
const KIND_LABELS = { personal: "Personal", shared: "Shared", ephemeral: "Ephemeral", pool: "Pool" };
const STATUS_TONES = { online: "ok", degraded: "warn", offline: "bad" };
const JOB_TONES = {
  queued: "wait", waiting_for_worker: "wait", starting: "run", running: "run", stopping: "warn",
  finished: "ok", failed: "bad", stopped: "muted",
};

export function kindBadge(kind) {
  return { label: KIND_LABELS[kind] ?? kind, tone: `kind-${kind}` };
}

export function statusTone(status) {
  return STATUS_TONES[status] ?? "muted";
}

export function jobTone(state) {
  return JOB_TONES[state] ?? "muted";
}

export function stateLabel(state) {
  return String(state).replaceAll("_", " ");
}

const UPDATE_HOLD_TEXT = { waiting: "worker waits for an update", installing: "worker is being updated" };

/** Why queued jobs of a worker do not start (`worker_update` of a job or board worker); "" without a pending update. */
export function updateHoldText(workerUpdate) {
  return UPDATE_HOLD_TEXT[workerUpdate] ?? "";
}

export function jobStateText(job) {
  return [stateLabel(job.state), updateHoldText(job.worker_update)].filter(Boolean).join(" · ");
}

export function isStoppable(job) {
  return STOPPABLE_JOB_STATES.has(job.state);
}

export function isTerminal(job) {
  return TERMINAL_JOB_STATES.has(job.state);
}

/** Server-side eligibility (`Gpu.usable`); unknown activity is never counted as free. */
export function gpuSummary(gpus) {
  if (!gpus?.length) return "no GPUs";
  const free = gpus.filter((gpu) => gpu.usable === true).length;
  return `${free}/${gpus.length} GPUs free`;
}

const NO_DATA = "no data yet";

function known(...values) {
  return values.every((value) => typeof value === "number" && Number.isFinite(value));
}

function cpuText(cpu) {
  if (!cpu || !known(cpu.cores)) return NO_DATA;
  return known(cpu.load1) ? `${cpu.cores} cores · load ${cpu.load1}` : `${cpu.cores} cores`;
}

function ramText(ram) {
  if (!ram || !known(ram.total_gb)) return NO_DATA;
  return known(ram.used_gb) ? `${ram.used_gb}/${ram.total_gb} GB` : `${ram.total_gb} GB`;
}

function volumeFreeText(volume) {
  if (!known(volume.free_gb)) return NO_DATA;
  return known(volume.total_gb) ? `${Math.round(volume.free_gb)}/${Math.round(volume.total_gb)} GB free` : `${Math.round(volume.free_gb)} GB free`;
}

const OVERLAY_LABELS = {
  dir: "persistent overlay directory",
  image: "persistent overlay image",
  tmpfs: "temporary overlay (system changes lost on restart)",
  none: "no writable overlay",
};

/** Root filesystem overlay summary; "" when the daemon did not report one. */
function overlayText(overlay) {
  if (!overlay) return "";
  const label = OVERLAY_LABELS[overlay.kind] ?? overlay.kind;
  const free = known(overlay.free_mb) ? `${(overlay.free_mb / 1024).toFixed(1)} GB free` : "";
  const size = known(overlay.size_mb) ? `of ${(overlay.size_mb / 1024).toFixed(1)} GB` : "";
  const space = [free, size].filter(Boolean).join(" ");
  return space ? `${label} (${space})` : label;
}

function plural(count, noun) {
  return `${count} ${noun}${count === 1 ? "" : "s"}`;
}

/** Git revision with a 12 character hash; "-dirty" stays. */
function revisionText(revision) {
  return (revision ?? "").replace(/^([0-9a-f]{12})[0-9a-f]+/, "$1");
}

/** Update line of a worker card; "" when there was no update. */
function updateText(update, now) {
  if (!update) return "";
  const reason = update.message ? `: ${update.message}` : "";
  switch (update.state) {
    case "waiting": return `Update ${update.message}`;
    case "installing": return `Installing update${reason}`;
    case "succeeded": return `Updated ${relativeTime(update.finished_at, now)}${reason}`;
    default: return `Update failed ${relativeTime(update.finished_at, now)}${reason}`;
  }
}

/** Update buttons an admin gets. "Update" on an unsupported worker answers with the one-time command. */
function updateActions(worker) {
  const state = worker.update?.state;
  const pending = state === "waiting" || state === "installing";
  return {
    request: worker.kind !== "ephemeral" && !pending,
    force: worker.update_supported === true && (!pending || (state === "waiting" && !worker.update.force)),
    cancel: state === "waiting",
  };
}

/** Confirmation of a forced update: names what the restart ends. */
export function forceUpdateWarning(worker) {
  const { jobs, sessions } = worker.activity;
  const ended = sessions == null ? `${plural(jobs, "job")} and an unknown number of sessions` : `${plural(jobs, "job")} and ${plural(sessions, "session")}`;
  return `Update ${worker.name} without waiting? The restart ends ${ended} running on it.`;
}

/** Notice after "Update all workers". */
export function updateAllNotice({ requested, unsupported, command }) {
  const lines = [`Update requested for ${plural(requested.length, "worker")}.`];
  if (unsupported.length) {
    lines.push(`Not updatable remotely yet: ${unsupported.map((worker) => worker.name).join(", ")}. Run this once on each host:`, command);
  }
  return lines.join("\n");
}

/** WorkerView → card data. */
export function workerCard(worker, now) {
  return {
    id: worker.id,
    name: worker.name,
    kind: kindBadge(worker.kind),
    group: worker.group?.name ?? "—",
    status: worker.status,
    statusTone: statusTone(worker.status),
    healthReasons: worker.health_reasons ?? [],
    missingStorages: (worker.missing_storages ?? []).map((storage) => storage.name),
    storages: (worker.storages ?? []).map((storage) => ({
      name: storage.name,
      path: storage.path,
      writeVerified: storage.write_verified_at == null ? "not verified" : `verified ${relativeTime(storage.write_verified_at, now)}`,
      pathOk: storage.path_ok !== false,
      pathProblem: storage.path_ok === false ? (storage.path_error || `wrong path, expected /data/${storage.name}`) : "",
    })),
    gpus: gpuSummary(worker.gpus),
    cpu: cpuText(worker.cpu),
    ram: ramText(worker.ram),
    heartbeat: worker.last_heartbeat == null ? NO_DATA : relativeTime(worker.last_heartbeat, now),
    localVolumes: (worker.local_volumes ?? []).map((volume) => ({
      name: volume.name,
      path: volume.path,
      free: volumeFreeText(volume),
    })),
    cachePath: worker.cache_path ?? "",
    overlay: overlayText(worker.overlay),
    overlayTemporary: worker.overlay?.kind === "tmpfs" || worker.overlay?.kind === "none",
    homeMounts: (worker.home_mounts ?? []).map((name) => `~/${name}`),
    isPool: worker.kind === "pool",
    isOwnedPool: worker.kind === "pool" && worker.machine_id_hash != null,
    poolEnabled: worker.kind === "pool" ? worker.pool_enabled !== false : false,
    ownerActive: worker.kind === "pool" ? Boolean(worker.owner_active) : false,
    ownerActiveReason: worker.owner_active_reason ?? "",
    memoryLimitMb: typeof worker.memory_limit_mb === "number" ? worker.memory_limit_mb : 0,
    revision: revisionText(worker.image_revision),
    update: updateText(worker.update, now),
    updateFailed: worker.update?.state === "failed",
    updateActions: updateActions(worker),
  };
}


/** Runtime so far (running) or total (finished). */
export function jobRuntime(job, now) {
  if (job.started_at == null) return "—";
  return formatDuration((job.finished_at ?? now) - job.started_at);
}

/** Own jobs: live ones first (newest first), then history (newest finish first). */
export function partitionJobs(jobs) {
  const live = jobs.filter((job) => !isTerminal(job)).sort((a, b) => b.created_at - a.created_at);
  const done = jobs.filter(isTerminal).sort((a, b) => (b.finished_at ?? 0) - (a.finished_at ?? 0));
  return { live, done };
}

/** Target cards and declared minimums as [label, value] pairs; nothing for what the job does not declare. */
export function jobNeeds(job) {
  const rows = [];
  if (job.gpus) rows.push(["Target GPUs", job.gpus.map((index) => index ?? "missing").join(", ")]);
  const minimums = [];
  if (job.min_vram_gb != null) minimums.push(`${job.min_vram_gb} GB VRAM per GPU`);
  if (job.min_ram_gb != null) minimums.push(`${job.min_ram_gb} GB RAM`);
  if (job.min_cpus != null) minimums.push(`${job.min_cpus} CPUs`);
  if (minimums.length) rows.push(["Declared minimums", minimums.join(", ")]);
  return rows;
}

/** Exit summary for finished jobs. */
export function jobOutcome(job) {
  if (job.stop_reason) return `stopped: ${job.stop_reason}`;
  if (job.exit_code != null) return `exit ${job.exit_code}`;
  return isTerminal(job) ? stateLabel(job.state) : "—";
}

/** POSIX single-quote a value for display in copyable shell commands. */
export function shellQuote(value) {
  if (/^[A-Za-z0-9_./:@%+=,-]+$/.test(value)) return value;
  return `'${String(value).replaceAll("'", `'\\''`)}'`;
}

/** Command that opens a notebook on the user's computer; null when it has ended or its port is unknown. */
export function notebookCommand(notebook, worker) {
  const live = notebook.state === "starting" || notebook.state === "running";
  return live && notebook.remote_port !== null ? `wh tunnel ${shellQuote(worker)} ${notebook.remote_port}` : null;
}

/** Command an admin runs on a share root to create the storage marker (§7). */
export function storageMarkerCommand(storageId, root) {
  const trimmed = (root ?? "").trim().replace(/\/+$/, "");
  const target = trimmed ? shellQuote(`${trimmed}/.wh-storage`) : "<root>/.wh-storage";
  return `echo ${storageId} > ${target}`;
}

/** Storage names double as container directories `/data/<name>` (CONTRACTS §4.2, §7). */
export const STORAGE_NAME_PATTERN = "[a-z0-9][a-z0-9_\\-]{0,63}";

/** `~/.config/wh-worker/storages.json` entry binding a host path to `/data/<name>` (§9). */
export function storagesJsonEntry(name, hostPath) {
  const trimmed = (hostPath ?? "").trim().replace(/(.)\/+$/, "$1");
  return JSON.stringify({ name, host_path: trimmed || "/abs/path" });
}

/** StorageVerification → rows plus an overall verdict. */
export function verificationSummary(verification) {
  const results = verification?.results ?? [];
  const rows = results.map((result) => ({
    worker: result.worker_name ?? result.worker_id,
    role: result.role,
    path: result.path ?? "—",
    ok: result.ok === true,
    detail: result.ok ? "payload seen" : (result.error || "payload not seen"),
  }));
  if (!verification?.writer) {
    return { verdict: rows.length ? "No online worker reports this storage at its canonical path." : "No online worker reports this storage.", ok: false, rows };
  }
  const failed = rows.filter((row) => !row.ok).length;
  return {
    verdict: failed ? `${failed} of ${rows.length} workers failed verification.` : `All ${rows.length} workers verified.`,
    ok: failed === 0,
    rows,
  };
}

/** Install token panel data (InstallTokenView). */
export function installTokenView(token, now) {
  return {
    command: token.command,
    kind: token.kind,
    expires: token.expires_at <= now ? "expired" : `expires ${relativeTime(token.expires_at, now)}`,
  };
}

/** One-command setup panel data (SetupTokenView, CONTRACTS §4.1). */
export function setupTokenView(token, now) {
  return {
    command: token.command,
    expires: token.expires_at <= now ? "expired" : `expires ${relativeTime(token.expires_at, now)}`,
    includes: token.worker === "persistent"
      ? "API key, OMP extension, Claude Code MCP server and this machine as your personal worker"
      : "API key, OMP extension and Claude Code MCP server",
  };
}

/** Manual client setup commands (CONTRACTS §10) for people who skip the one-liner. */
export function manualSetupCommands(origin) {
  return [
    "mkdir -p \"${AGENT_SECRETS_DIR:-$HOME/.config/agent-secrets}\" ~/.config/worker-harness && chmod 700 \"${AGENT_SECRETS_DIR:-$HOME/.config/agent-secrets}\" ~/.config/worker-harness",
    "(umask 077; read -rsp 'API key: ' key && printf '%s\\n' \"$key\" > \"${AGENT_SECRETS_DIR:-$HOME/.config/agent-secrets}/worker-harness.api-key\")",
    `printf '{"orchestrator_url": %s}\\n' ${shellQuote(JSON.stringify(origin))} > ~/.config/worker-harness/config.json`,
    "omp plugin install github:xeTaiz/worker-harness",
    "git clone --depth 1 https://github.com/xeTaiz/worker-harness ~/.local/share/worker-harness/repo && (cd ~/.local/share/worker-harness/repo/client && bun install --production)",
    "claude mcp add -s user worker-harness -- bun --no-env-file --config=/dev/null ~/.local/share/worker-harness/repo/client/src/mcp/main.ts --client-key claude-$(hostname -s)",
  ];
}

/** Invite code panel data. */
export function inviteView(invite, now) {
  return { code: invite.code, expires: `expires ${relativeTime(invite.expires_at, now)}` };
}

/**
 * Same policy as the server's `USERNAME_PATTERN` (auth/credentials.py): 2–32 chars.
 * The hyphen is escaped because HTML `pattern` compiles with the `v` flag.
 */
export const USERNAME_PATTERN = "[a-z0-9][a-z0-9\\-]{1,31}";
export const USERNAME_MAX_LENGTH = 32;
