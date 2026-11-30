// Pure data transforms from API shapes (CONTRACTS §4) to display rows.
import { formatDuration, formatEta, relativeTime } from "./format.js";

const ACTIVE_QUEUE_STATES = new Set(["starting", "running", "stopping"]);
const STOPPABLE_JOB_STATES = new Set(["queued", "starting", "running", "waiting_for_worker"]);
const TERMINAL_JOB_STATES = new Set(["finished", "failed", "stopped", "lost"]);
const KIND_LABELS = { personal: "Personal", shared: "Shared", ephemeral: "Ephemeral" };
const STATUS_TONES = { online: "ok", degraded: "warn", offline: "bad" };
const JOB_TONES = {
  queued: "wait", waiting_for_worker: "wait", starting: "run", running: "run", stopping: "warn",
  finished: "ok", failed: "bad", stopped: "muted", lost: "bad",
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

export function isStoppable(job) {
  return STOPPABLE_JOB_STATES.has(job.state);
}

export function isTerminal(job) {
  return TERMINAL_JOB_STATES.has(job.state);
}

/** One queue entry as shown on the board. */
export function queueEntryRow(entry, now) {
  const active = ACTIVE_QUEUE_STATES.has(entry.state);
  return {
    jobId: entry.job_id,
    position: active || entry.position == null ? "active" : String(entry.position),
    owner: entry.owner?.username ?? "—",
    name: entry.name,
    gpus: entry.gpu_count,
    state: stateLabel(entry.state),
    tone: jobTone(entry.state),
    expected: entry.expected_seconds == null ? "unknown" : formatDuration(entry.expected_seconds),
    eta: active ? "running" : formatEta(entry.eta_start, now),
    mine: entry.mine === true,
  };
}

/** Splits a QueueBoard into active and waiting rows, waiting ordered by position. */
export function queueSections(queue, now) {
  const entries = queue?.entries ?? [];
  const active = entries.filter((entry) => ACTIVE_QUEUE_STATES.has(entry.state));
  const waiting = entries
    .filter((entry) => !ACTIVE_QUEUE_STATES.has(entry.state))
    .sort((a, b) => (a.position ?? Infinity) - (b.position ?? Infinity));
  return {
    active: active.map((entry) => queueEntryRow(entry, now)),
    waiting: waiting.map((entry) => queueEntryRow(entry, now)),
  };
}

/** GET /board → cards ordered by group then worker name. */
export function boardCards(board, now) {
  return [...(board ?? [])]
    .sort((a, b) => (a.worker.group?.name ?? "").localeCompare(b.worker.group?.name ?? "")
      || a.worker.name.localeCompare(b.worker.name))
    .map(({ worker, queue }) => {
      const sections = queueSections(queue, now);
      return {
        workerId: worker.id,
        name: worker.name,
        kind: kindBadge(worker.kind),
        group: worker.group?.name ?? "—",
        revision: queue?.revision ?? 0,
        summary: `${sections.active.length} running · ${sections.waiting.length} waiting`,
        ...sections,
      };
    });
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

/** Exit summary for finished jobs. */
export function jobOutcome(job) {
  if (job.stop_reason) return `stopped: ${job.stop_reason}`;
  if (job.exit_code != null) return `exit ${job.exit_code}`;
  return isTerminal(job) ? stateLabel(job.state) : "—";
}

/** Accepts only http(s) URLs (tunnel tickets) so a server value can never become `javascript:`. */
export function safeHttpUrl(url, base) {
  try {
    const parsed = new URL(url, base);
    return parsed.protocol === "http:" || parsed.protocol === "https:" ? parsed.href : null;
  } catch {
    return null;
  }
}

/** POSIX single-quote a value for display in copyable shell commands. */
export function shellQuote(value) {
  if (/^[A-Za-z0-9_./:@%+=,-]+$/.test(value)) return value;
  return `'${String(value).replaceAll("'", `'\\''`)}'`;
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
    "mkdir -p ~/.config/worker-harness && chmod 700 ~/.config/worker-harness",
    "(umask 077; read -rsp 'API key: ' key && printf '%s\\n' \"$key\" > ~/.config/worker-harness/api-key)",
    `printf '{"orchestrator_url": %s}\\n' ${shellQuote(JSON.stringify(origin))} > ~/.config/worker-harness/config.json`,
    "omp plugin install github:xeTaiz/worker-harness",
    "git clone --depth 1 https://github.com/xeTaiz/worker-harness ~/.local/share/worker-harness/repo && (cd ~/.local/share/worker-harness/repo/client && bun install --production)",
    "claude mcp add -s user worker-harness -- bun ~/.local/share/worker-harness/repo/client/src/mcp/main.ts --client-key claude-$(hostname -s)",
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
