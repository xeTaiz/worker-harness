// Pure layout logic for the per-GPU timeline board (GET /board, CONTRACTS §4.4).
// Times are Unix seconds; geometry is in fractions of one 24 h day row so the DOM
// only multiplies by the lane width.
import { formatDuration } from "./format.js";
import { jobNeeds } from "./models.js";

export const DAY = 86400;
export const MAX_DAYS = 7;
export const VRAM_CLASSES = ["<24", ">=24", ">=48", ">=80"];
const VRAM_RANK = { "<24": 0, ">=24": 1, ">=48": 2, ">=80": 3 };
const ACTIVE_STATES = new Set(["starting", "running", "stopping"]);

/** Hues chosen to stay distinguishable on both light and dark backgrounds. */
export const USER_HUES = [210, 145, 30, 275, 350, 185, 55, 320, 100, 240, 12, 160];

export function isActiveJob(job) {
  return ACTIVE_STATES.has(job.state);
}

/** Queued jobs may be reordered; the running job never. */
export function isDraggable(worker, job) {
  return worker.can_reorder === true && job.state === "queued" && job.queue_position != null;
}

/** "<24" is its own class; ">=N" includes every larger class. */
export function vramMatches(gpuClass, cls) {
  if (!cls) return true;
  if (cls === "<24") return gpuClass === "<24";
  return (VRAM_RANK[gpuClass] ?? -1) >= VRAM_RANK[cls];
}

const NAME_NOISE = /\b(?:NVIDIA|GeForce|RTX|Tesla|Workstation Edition|Server Edition|Generation)\b/gi;

/** Display name without vendor/brand noise: "NVIDIA GeForce RTX 3090" → "3090". */
export function trimGpuName(name) {
  if (!name) return "";
  const trimmed = String(name).replace(NAME_NOISE, " ").replace(/\s+/g, " ").trim();
  return trimmed || String(name).trim();
}

/** Marketed size in GB: drivers report a bit less (A6000: 49140 MiB → 48). Prefers the server's value. */
export function nominalGb(gpu) {
  if (Number.isFinite(gpu?.memory_nominal_gb)) return gpu.memory_nominal_gb;
  const mb = gpu?.memory_total_mb;
  return Number.isFinite(mb) && mb > 0 ? Math.round(mb / 1024) : null;
}

/** VRAM class from a nominal size in GB (unknown counts as "<24"), as on the server. */
export function vramClassOf(gb) {
  if (gb >= 80) return ">=80";
  if (gb >= 48) return ">=48";
  if (gb >= 24) return ">=24";
  return "<24";
}

export function gpuVramClass(gpu) {
  const gb = nominalGb(gpu);
  return gb == null ? gpu?.vram_class ?? "<24" : vramClassOf(gb);
}

/**
 * Filter: `gpuTypes` trimmed names, `vram` classes; each multi-select, empty = all.
 * A GPU matches when its type is selected and it matches any selected class.
 */
export function gpuMatches(gpu, { gpuTypes = [], vram = [] } = {}) {
  return (!gpuTypes.length || gpuTypes.includes(trimGpuName(gpu.name)))
    && (!vram.length || vram.some((cls) => vramMatches(gpuVramClass(gpu), cls)));
}

export const FILTER_KEY = "wh-board-filter";

/** Stored filter (JSON) → `{gpuTypes, vram}` with only known values; garbage → empty filter. */
export function parseFilter(text) {
  let raw = null;
  try { raw = JSON.parse(text ?? "null"); } catch { raw = null; }
  const strings = (value) => (Array.isArray(value) ? [...new Set(value.filter((item) => typeof item === "string" && item))] : []);
  return {
    gpuTypes: strings(raw?.gpuTypes),
    vram: strings(raw?.vram).filter((cls) => VRAM_CLASSES.includes(cls)),
  };
}

/** Toggles `value` in a multi-select list, keeping `order` (if given) for stable storage. */
export function toggleValue(list, value, order = null) {
  const next = list.includes(value) ? list.filter((item) => item !== value) : [...list, value];
  return order ? order.filter((item) => next.includes(item)) : next.sort((a, b) => a.localeCompare(b));
}

/** Distinct trimmed GPU model names for the type filter. */
export function gpuTypes(workers) {
  const names = new Set();
  for (const worker of workers ?? []) for (const gpu of worker.gpus ?? []) if (gpu.name) names.add(trimGpuName(gpu.name));
  return [...names].sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
}

/** Workers ordered by group then name, GPUs reduced to the filter; workers without matching GPUs drop out. */
export function filterWorkers(workers, filter = {}) {
  return [...(workers ?? [])]
    .sort((a, b) => (a.group?.name ?? "").localeCompare(b.group?.name ?? "") || a.name.localeCompare(b.name))
    .map((worker) => ({ ...worker, gpus: (worker.gpus ?? []).filter((gpu) => gpuMatches(gpu, filter)) }))
    .filter((worker) => worker.gpus.length > 0);
}

/** Day rows needed to show every projected end (at least 1, at most MAX_DAYS). */
export function dayCount(workers, origin) {
  let last = origin;
  for (const worker of workers ?? []) for (const job of worker.jobs ?? []) if (Number.isFinite(job.end)) last = Math.max(last, job.end);
  return Math.min(MAX_DAYS, Math.max(1, Math.ceil((last - origin) / DAY)));
}

/** Day rows a lane shows: day 0 always, later days only when the GPU has a job in them. */
export function laneDays(lane) {
  return lane.rows.map((row, day) => day).filter((day) => day === 0 || lane.rows[day].length > 0);
}

/**
 * Splits [start, end] into per-day segments relative to `origin` (day row 0 starts
 * at origin). Time before origin is clipped. `x`/`width` are fractions of a day.
 */
export function splitInterval(start, end, origin, days = MAX_DAYS) {
  const segments = [];
  const from = Math.max(start, origin);
  if (!(end > from)) return segments;
  for (let day = Math.floor((from - origin) / DAY); day < days; day += 1) {
    const dayStart = origin + day * DAY;
    if (dayStart >= end) break;
    const a = Math.max(from, dayStart);
    const b = Math.min(end, dayStart + DAY);
    if (b <= a) continue;
    segments.push({ day, x: (a - dayStart) / DAY, width: (b - a) / DAY, continuesBefore: a > start, continuesAfter: b < end });
  }
  return segments;
}

/**
 * Per-GPU lanes of one worker: `rows[day]` holds block segments, `running` the
 * active jobs on that GPU, `beyond` jobs starting after the last day row.
 * Jobs without GPU indices (offline worker, never fits) are `unplaced`.
 */
export function workerLanes(worker, origin, days) {
  const lanes = (worker.gpus ?? []).map((gpu) => ({ gpu, rows: Array.from({ length: days }, () => []), running: [], beyond: 0 }));
  const byIndex = new Map(lanes.map((lane) => [lane.gpu.index, lane]));
  const unplaced = [];
  for (const job of worker.jobs ?? []) {
    const indices = job.gpu_indices ?? [];
    if (!indices.length) { unplaced.push(job); continue; }
    const segments = splitInterval(job.start, job.end, origin, days);
    for (const index of indices) {
      const lane = byIndex.get(index);
      if (!lane) continue;
      if (isActiveJob(job)) lane.running.push(job);
      if (!segments.length && job.start >= origin + days * DAY) lane.beyond += 1;
      for (const segment of segments) lane.rows[segment.day].push({ job, ...segment });
    }
  }
  return { lanes, unplaced };
}

/** Heading of the jobs without a place on the timeline. */
export function unplacedLabel(worker) {
  if (worker.status === "offline") return "Queued while offline:";
  return worker.worker_update ? "Waiting for the worker update:" : "Waiting for enough GPUs:";
}

/** Clock ticks every 3 h (local time) within one day row starting at `origin`. */
export function timeTicks(origin) {
  const ticks = [];
  const cursor = new Date(origin * 1000);
  cursor.setMinutes(0, 0, 0);
  if (cursor.getTime() < origin * 1000) cursor.setHours(cursor.getHours() + 1);
  while (cursor.getTime() < (origin + DAY) * 1000) {
    if (cursor.getHours() % 3 === 0) {
      ticks.push({ x: (cursor.getTime() / 1000 - origin) / DAY, label: `${String(cursor.getHours()).padStart(2, "0")}:00` });
    }
    cursor.setHours(cursor.getHours() + 1);
  }
  return ticks;
}

/** 32-bit FNV-1a; stable across sessions and browsers. */
function hash(text) {
  let value = 0x811c9dc5;
  for (let i = 0; i < text.length; i += 1) {
    value ^= text.charCodeAt(i);
    value = Math.imul(value, 0x01000193);
  }
  return value >>> 0;
}

/** Stable palette hue per username. */
export function userHue(username) {
  return USER_HUES[hash(String(username ?? "")) % USER_HUES.length];
}

export function isAssumed(job) {
  return job.start_assumed === true || job.end_assumed === true;
}

/** Block label variants: full ("≈ana · high") and short ("ana"). */
export function blockLabel(job) {
  const user = job.owner?.username ?? "?";
  const prefix = isAssumed(job) ? "≈" : "";
  return { full: `${prefix}${user} · ${job.priority}`, short: `${prefix}${user}` };
}

const CHAR_PX = 6.6;
const LABEL_PAD_PX = 12;

/** Which label fits into a block `widthPx` wide: "full", "short" or "none" (hover only). */
export function labelMode(widthPx, label) {
  if (widthPx >= label.full.length * CHAR_PX + LABEL_PAD_PX) return "full";
  if (widthPx >= label.short.length * CHAR_PX + LABEL_PAD_PX) return "short";
  return "none";
}

/** "14:30" today, "Tue 14:30" on other days (local time). */
export function formatClock(timestamp, now) {
  if (timestamp == null || !Number.isFinite(timestamp)) return "—";
  const date = new Date(timestamp * 1000);
  const time = `${String(date.getHours()).padStart(2, "0")}:${String(date.getMinutes()).padStart(2, "0")}`;
  if (new Date(now * 1000).toDateString() === date.toDateString()) return time;
  return `${date.toLocaleDateString(undefined, { weekday: "short" })} ${time}`;
}

/** Date label of a day row ("Tue 1 Dec"), from the row's start. */
export function dayLabel(origin, day) {
  return new Date((origin + day * DAY) * 1000).toLocaleDateString(undefined, { weekday: "short", day: "numeric", month: "short" });
}

/** "2 jobs moved ahead by bob (+45m)" lines plus the total. */
export function delaySummary(delay) {
  const total = delay?.total_seconds ?? 0;
  const movers = [...(delay?.moved_ahead ?? [])].sort((a, b) => b.delay_seconds - a.delay_seconds);
  return {
    total: total > 0 ? formatDuration(total) : "none",
    movers: movers.map((mover) => `${mover.username}: ${mover.moves} ${mover.moves === 1 ? "move" : "moves"}, +${formatDuration(mover.delay_seconds)}`),
  };
}

/** Hover/focus details as [label, value] pairs. */
export function jobDetails(job, now) {
  const approx = (flag) => (flag ? "≈" : "");
  const expected = job.expected_seconds == null ? "unknown (assumed 1h)" : formatDuration(job.expected_seconds);
  const delay = delaySummary(job.delay);
  const rows = [
    ["User", job.owner?.username ?? "—"],
    ["Job", job.name],
    ["Priority", job.priority],
    ["State", String(job.state).replaceAll("_", " ") + (job.queue_position != null ? ` (#${job.queue_position})` : "")],
    ["GPUs", `${job.gpu_count}${job.gpu_indices?.length ? ` (${job.gpu_indices.join(", ")})` : ""}`],
    ...jobNeeds(job),
    [isActiveJob(job) ? "Started" : "Projected start", `${approx(job.start_assumed)}${formatClock(job.start, now)}`],
    [isActiveJob(job) ? "Expected finish" : "Projected end", `${approx(job.end_assumed)}${formatClock(job.end, now)}`],
    ["Expected duration", expected],
    ["Delayed by others", delay.total],
  ];
  for (const mover of delay.movers) rows.push(["", mover]);
  return rows;
}

/** Accessible name of a block. */
export function jobAriaLabel(job, now) {
  const assumed = isAssumed(job) ? "estimated " : "";
  const when = isActiveJob(job) ? `running, ${assumed}finishes ${formatClock(job.end, now)}`
    : `queued #${job.queue_position ?? "?"}, ${assumed}starts ${formatClock(job.start, now)}`;
  return `${job.name} by ${job.owner?.username ?? "unknown"}, ${job.priority} priority, ${when}`;
}

const byStart = (a, b) => (a ?? Infinity) - (b ?? Infinity);

/** Best `new_job` entry: shortest queue (`tail_start`), tie → earliest `head_start`; null starts last. */
export function bestEntry(entries) {
  let best = null;
  for (const entry of entries ?? []) {
    if (entry.tail_start == null && entry.head_start == null) continue;
    if (!best || byStart(entry.tail_start, best.tail_start) < 0
      || (byStart(entry.tail_start, best.tail_start) === 0 && byStart(entry.head_start, best.head_start) < 0)) best = entry;
  }
  return best;
}

/** The GPU row's own `new_job` projection (a 1-GPU job on exactly that GPU). */
export function laneNewJob(gpu) {
  return gpu.new_job ?? null;
}

/**
 * One row per VRAM class: shortest queue (earliest `tail_start`), priority
 * (earliest `head_start`) and the best worker (shortest queue, tie → earliest
 * head). Only `new_job` entries of a matching class (and selected GPU type)
 * count: each is projected on that class's GPUs only, so a free small GPU never
 * makes a busy large class look available.
 */
export function queueSummary(workers, { gpuTypes = [] } = {}) {
  return VRAM_CLASSES.map((cls) => {
    const entries = (workers ?? []).flatMap((worker) => (worker.new_job ?? [])
      .filter((entry) => vramMatches(entry.vram_class, cls) && (!gpuTypes.length || gpuTypes.includes(trimGpuName(entry.gpu_name))))
      .map((entry) => ({ ...entry, worker: worker.name })));
    const best = bestEntry(entries);
    const head = entries.filter((entry) => entry.head_start != null).sort((a, b) => a.head_start - b.head_start)[0] ?? null;
    return {
      key: cls,
      workers: new Set(entries.map((entry) => entry.worker)).size,
      tail: best?.tail_start != null ? { start: best.tail_start, assumed: best.assumed === true } : null,
      head: head ? { start: head.head_start, assumed: head.assumed === true } : null,
      worker: best?.worker ?? null,
    };
  });
}

const HOUR = 3600;

/**
 * Color bucket of a wait in seconds: "now" (≤ 0), "lt3h", "lt8h", "lt1d", then
 * "d1"…"d7" (whole days waited, capped at 7). null → "none" (cannot be projected).
 */
export function waitTone(seconds) {
  if (seconds == null || !Number.isFinite(seconds)) return "none";
  if (seconds <= 0) return "now";
  if (seconds < 3 * HOUR) return "lt3h";
  if (seconds < 8 * HOUR) return "lt8h";
  if (seconds < DAY) return "lt1d";
  return `d${Math.min(MAX_DAYS, Math.floor(seconds / DAY))}`;
}

/** Chip for a projected start: text ("Now", "≈2h 07m", "—") and color tone. */
export function waitChip(start, now, assumed = false) {
  if (start == null) return { text: "—", tone: "none" };
  const wait = start - now;
  const prefix = assumed ? "≈" : "";
  return { text: `${prefix}${wait <= 0 ? "Now" : formatDuration(wait)}`, tone: waitTone(wait) };
}

function queueOrder(jobs) {
  return (jobs ?? []).filter((job) => job.state === "queued" && job.queue_position != null)
    .sort((a, b) => a.queue_position - b.queue_position);
}

/**
 * 1-based `to_position` for dropping `draggedId` at `time` on the lane of
 * `gpuIndex`: before the first queued job on that lane whose midpoint is at or
 * after `time`, otherwise after the lane's last queued job. An empty lane falls
 * back to all queued jobs. Returns null when the order on that lane would not
 * change (e.g. dropping a job right where it already is).
 */
export function dropPosition(jobs, draggedId, gpuIndex, time) {
  const order = queueOrder(jobs);
  const from = order.findIndex((job) => job.job_id === draggedId);
  if (from < 0) return null;
  const rest = order.filter((job) => job.job_id !== draggedId);
  const onLane = rest.filter((job) => (job.gpu_indices ?? []).includes(gpuIndex));
  const candidates = onLane.length ? onLane : rest;
  const before = candidates.find((job) => (job.start + job.end) / 2 >= time);
  if (onLane.length && (order[from].gpu_indices ?? []).includes(gpuIndex)) {
    const lane = order.filter((job) => job.job_id === draggedId || onLane.includes(job));
    const own = lane.findIndex((job) => job.job_id === draggedId);
    if (before ? lane[own + 1] === before : own === lane.length - 1) return null;
  }
  const index = before ? rest.indexOf(before) : candidates.length ? rest.indexOf(candidates.at(-1)) + 1 : 0;
  return index === from ? null : index + 1;
}

/** Keyboard reorder: one step earlier (-1) or later (+1); null at the ends. */
export function stepPosition(jobs, jobId, delta) {
  const order = queueOrder(jobs);
  const from = order.findIndex((job) => job.job_id === jobId);
  if (from < 0) return null;
  const to = from + delta;
  return to < 0 || to >= order.length ? null : to + 1;
}

/** QueuePreview impacts split for the confirm dialog. */
export function previewImpacts(preview, jobs, me) {
  const names = new Map((jobs ?? []).map((job) => [job.job_id, job.name]));
  const rows = (preview?.impacts ?? []).map((impact) => ({
    jobId: impact.job_id,
    name: names.get(impact.job_id) ?? impact.job_id,
    owner: impact.owner?.username ?? "—",
    delaySeconds: impact.delay_seconds,
  }));
  const delayed = rows.filter((row) => row.delaySeconds > 0).sort((a, b) => b.delaySeconds - a.delaySeconds);
  return {
    others: delayed.filter((row) => row.owner !== me),
    mine: delayed.filter((row) => row.owner === me),
    earlier: rows.filter((row) => row.delaySeconds < 0).length,
  };
}
