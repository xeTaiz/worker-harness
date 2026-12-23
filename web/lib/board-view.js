// Board page DOM: per-GPU timeline (GET /board, CONTRACTS §4.4) with filters,
// shortest-queue summary, hover/focus details and drag-and-drop reordering via
// the queue preview/commit endpoints. Layout math lives in board.js.
import { ApiError } from "./api.js";
import {
  blockLabel, DAY, dayCount, dayLabel, dropPosition, FILTER_KEY, filterWorkers, formatClock, gpuTypes, isActiveJob,
  isAssumed, isDraggable, jobAriaLabel, jobDetails, labelMode, laneDays, laneNewJob, nominalGb, parseFilter,
  previewImpacts, queueSummary, stepPosition, timeTicks, toggleValue, trimGpuName, unplacedLabel, userHue, VRAM_CLASSES,
  waitChip, workerLanes,
} from "./board.js";
import { badge, h, muted, section, showError, showNotice, table } from "./dom.js";
import { formatDuration } from "./format.js";
import { kindBadge, statusTone, updateHoldText } from "./models.js";

const REFRESH_MS = 10_000;
const VRAM_LABELS = { "<24": "< 24 GB", ">=24": "≥ 24 GB", ">=48": "≥ 48 GB", ">=80": "≥ 80 GB" };
const enc = encodeURIComponent;

function loadFilter() {
  try { return parseFilter(localStorage.getItem(FILTER_KEY)); } catch { return parseFilter(null); }
}

function saveFilter(filter) {
  try {
    if (filter.gpuTypes.length || filter.vram.length) localStorage.setItem(FILTER_KEY, JSON.stringify(filter));
    else localStorage.removeItem(FILTER_KEY);
  } catch { /* storage unavailable: the filter just does not persist */ }
}

/** Rounded wait chip ("Now", "2h 07m", "≈1d 3h"), colored by how long the wait is. */
function chip(start, now, assumed, title = "") {
  const { text, tone } = waitChip(start, now, assumed);
  return h("span", { class: `wait-chip tone-${tone}`, text, title: title || null });
}

export function mountBoard({ api, view, isCurrent, session }) {
  const state = {
    board: null, filter: loadFilter(), typesOpen: false, fetchedAt: 0,
    drag: null, modalOpen: false, pendingRender: false,
  };
  const filters = h("div", { class: "board-filters" });
  const summary = h("div", { class: "board-summary" });
  const timeline = h("div", { class: "timeline" }, muted("Loading board…"));
  const tooltip = h("div", { class: "board-tip", role: "tooltip", id: "board-tip", hidden: true });
  const dialog = h("dialog", { class: "board-dialog", "aria-labelledby": "board-dialog-title" });
  view.append(section("Job board", filters, summary, timeline), tooltip, dialog);

  const me = () => session?.user?.username ?? null;
  const busy = () => state.drag !== null || state.modalOpen;

  // The GPU type dropdown closes on a click outside it or on Escape.
  const closeTypes = (event) => {
    if (!isCurrent()) { removeEventListener("pointerdown", closeTypes); removeEventListener("keydown", closeTypes); return; }
    const menu = filters.querySelector(".multi-select");
    if (!menu?.open || (event.type === "pointerdown" && menu.contains(event.target)) || (event.type === "keydown" && event.key !== "Escape")) return;
    menu.open = false;
    state.typesOpen = false;
  };
  addEventListener("pointerdown", closeTypes);
  addEventListener("keydown", closeTypes);

  // ---- tooltip -------------------------------------------------------------
  function showTip(job, anchor, point) {
    const now = state.board.generated_at;
    tooltip.replaceChildren(h("dl", {}, jobDetails(job, now).flatMap(([label, value]) => [
      h("dt", { text: label }), h("dd", { text: value }),
    ])));
    tooltip.hidden = false;
    const rect = anchor.getBoundingClientRect();
    const tip = tooltip.getBoundingClientRect();
    let x = point ? point.x + 14 : rect.left;
    let y = point ? point.y + 16 : rect.bottom + 6;
    if (x + tip.width > innerWidth - 8) x = Math.max(8, innerWidth - tip.width - 8);
    if (y + tip.height > innerHeight - 8) y = Math.max(8, (point ? point.y : rect.top) - tip.height - 8);
    tooltip.style.left = `${x}px`;
    tooltip.style.top = `${y}px`;
  }
  const hideTip = () => { tooltip.hidden = true; };

  // ---- reorder -------------------------------------------------------------
  async function reorder(worker, job, toPosition) {
    if (toPosition == null) { showNotice("That drop does not change the queue order."); return; }
    state.modalOpen = true;
    try {
      const preview = await api(`/workers/${enc(worker.id)}/queue/preview`, {
        method: "POST", body: { job_id: job.job_id, to_position: toPosition },
      });
      openDialog(worker, job, preview);
    } catch (error) {
      state.modalOpen = false;
      clearMarks();
      showError(error);
      flushRender();
    }
  }

  function openDialog(worker, job, preview) {
    const impacts = previewImpacts(preview, worker.jobs, me());
    const delayTable = (rows) => table(["Job", "Owner", "Delay"], rows.map((row) => [row.name, row.owner, `+${formatDuration(row.delaySeconds)}`]));
    const close = () => { if (dialog.open) dialog.close(); };
    const confirm = h("button", { type: "button", class: "btn primary", text: "Confirm move" });
    const cancel = h("button", { type: "button", class: "btn", text: "Cancel", onclick: close });
    confirm.addEventListener("click", async () => {
      confirm.disabled = true;
      try {
        await api(`/workers/${enc(worker.id)}/queue/commit`, { method: "POST", body: { preview_id: preview.preview_id } });
        showNotice(`Moved ${job.name} to position ${preview.to_position}.`);
        state.fetchedAt = 0;
      } catch (error) {
        showError(error);
        if (error instanceof ApiError && error.status === 409) state.fetchedAt = 0;
      }
      close();
    });
    dialog.replaceChildren(
      h("h2", { id: "board-dialog-title", text: `Move “${job.name}” from #${preview.from_position} to #${preview.to_position}?` }),
      h("p", { class: "muted", text: `on ${worker.name}` }),
      h("h3", { text: "Delays for other people's jobs" }),
      impacts.others.length ? delayTable(impacts.others) : muted("Nobody else's job is delayed."),
      impacts.mine.length ? h("div", {}, h("h3", { text: "Your own jobs delayed" }), delayTable(impacts.mine)) : "",
      impacts.earlier ? muted(`${impacts.earlier} job${impacts.earlier === 1 ? "" : "s"} would start earlier.`) : "",
      muted("The preview is valid for 60 seconds."),
      h("div", { class: "row dialog-actions" }, cancel, confirm),
    );
    dialog.addEventListener("close", () => {
      state.modalOpen = false;
      clearMarks();
      flushRender(true);
    }, { once: true });
    dialog.showModal();
    confirm.focus();
  }

  function clearMarks() {
    for (const element of timeline.querySelectorAll(".moving, .drop-target")) element.classList.remove("moving", "drop-target");
    for (const element of timeline.querySelectorAll(".drop-line")) element.remove();
  }

  // ---- rendering -----------------------------------------------------------
  function jobBlock(worker, job, segment) {
    const draggable = isDraggable(worker, job);
    const label = blockLabel(job);
    const classes = ["job", `prio-${job.priority}`, isActiveJob(job) ? "running" : "queued"];
    if (isAssumed(job)) classes.push("assumed");
    if (job.mine) classes.push("mine");
    if (segment?.continuesBefore) classes.push("cont-before");
    if (segment?.continuesAfter) classes.push("cont-after");
    const block = h("div", {
      class: classes.join(" "), tabindex: "0", role: "button",
      "aria-label": jobAriaLabel(job, state.board.generated_at) + (draggable ? ". Alt+Left or Alt+Right to move" : ""),
      "aria-describedby": "board-tip", draggable: draggable ? true : null, "data-job": job.job_id,
    }, h("span", { class: "job-label", text: label.full }));
    block.style.setProperty("--hue", userHue(job.owner?.username));
    if (segment) {
      block.style.left = `${segment.x * 100}%`;
      block.style.width = `${segment.width * 100}%`;
    }
    block.dataset.full = label.full;
    block.dataset.short = label.short;
    block.addEventListener("pointerenter", (event) => { if (!busy()) showTip(job, block, { x: event.clientX, y: event.clientY }); });
    block.addEventListener("pointermove", (event) => { if (!busy() && !tooltip.hidden) showTip(job, block, { x: event.clientX, y: event.clientY }); });
    block.addEventListener("pointerleave", hideTip);
    block.addEventListener("focus", () => { if (!busy()) showTip(job, block); });
    block.addEventListener("blur", hideTip);
    if (job.mine) block.addEventListener("dblclick", () => { location.hash = `job/${enc(job.job_id)}`; });
    if (draggable) {
      block.addEventListener("keydown", (event) => {
        if (!event.altKey || (event.key !== "ArrowLeft" && event.key !== "ArrowRight")) return;
        event.preventDefault();
        hideTip();
        void reorder(worker, job, stepPosition(worker.jobs, job.job_id, event.key === "ArrowLeft" ? -1 : 1));
      });
      block.addEventListener("dragstart", (event) => {
        hideTip();
        state.drag = { workerId: worker.id, jobId: job.job_id };
        event.dataTransfer.effectAllowed = "move";
        event.dataTransfer.setData("text/plain", job.job_id);
        for (const element of timeline.querySelectorAll(`[data-job="${CSS.escape(job.job_id)}"]`)) element.classList.add("moving");
        timeline.querySelector(`[data-worker="${CSS.escape(worker.id)}"]`)?.classList.add("drop-target");
      });
      block.addEventListener("dragend", () => {
        state.drag = null;
        if (!state.modalOpen) { clearMarks(); flushRender(); }
      });
    }
    return block;
  }

  function dayTrack(worker, lane, day, lastDay) {
    const origin = state.board.generated_at;
    const track = h("div", { class: `track day-${day === 0 ? "first" : "later"}` });
    for (const tick of timeTicks(origin + day * DAY)) {
      const line = h("span", { class: "tick" });
      line.style.left = `${tick.x * 100}%`;
      track.append(line);
    }
    if (day === 0) track.append(h("span", { class: "now-line", title: "now" }));
    for (const segment of lane.rows[day]) track.append(jobBlock(worker, segment.job, segment));
    if (day === lastDay && lane.beyond) track.append(h("span", { class: "beyond", text: `+${lane.beyond} later` }));
    if (worker.can_reorder) {
      track.addEventListener("dragover", (event) => {
        if (state.drag?.workerId !== worker.id) return;
        event.preventDefault();
        event.dataTransfer.dropEffect = "move";
        const rect = track.getBoundingClientRect();
        let line = track.querySelector(".drop-line");
        if (!line) {
          for (const old of timeline.querySelectorAll(".drop-line")) old.remove();
          line = h("span", { class: "drop-line" });
          track.append(line);
        }
        line.style.left = `${Math.min(1, Math.max(0, (event.clientX - rect.left) / rect.width)) * 100}%`;
      });
      track.addEventListener("drop", (event) => {
        const drag = state.drag;
        if (drag?.workerId !== worker.id) return;
        event.preventDefault();
        const rect = track.getBoundingClientRect();
        const fraction = Math.min(1, Math.max(0, (event.clientX - rect.left) / rect.width));
        const job = worker.jobs.find((candidate) => candidate.job_id === drag.jobId);
        state.drag = null;
        if (!job) return;
        void reorder(worker, job, dropPosition(worker.jobs, job.job_id, lane.gpu.index, origin + (day + fraction) * DAY));
      });
    }
    return track;
  }

  function runningCard(lane) {
    const now = state.board.generated_at;
    if (!lane.running.length) {
      const note = lane.gpu.external_busy ? "busy outside the harness" : lane.gpu.usable ? "idle" : "unavailable";
      return h("div", { class: "lane-running muted", text: note });
    }
    return lane.running.map((job) => {
      const card = h("div", { class: `lane-running prio-${job.priority}` },
        h("span", { class: "user-dot" }),
        h("strong", { text: job.owner?.username ?? "?" }), ` · ${job.priority} · until ${job.end_assumed ? "≈" : ""}${formatClock(job.end, now)}`);
      card.style.setProperty("--hue", userHue(job.owner?.username));
      return card;
    });
  }

  function queueChips(gpu) {
    const now = state.board.generated_at;
    const entry = laneNewJob(gpu);
    const line = (label, start, title) => h("div", { class: "lane-wait" }, h("span", { class: "muted", text: label }),
      chip(start, now, entry?.assumed === true, title));
    return [
      line("Time to queue", entry?.tail_start ?? null, "Start of a new 1-GPU job appended to this queue"),
      line("Priority", entry?.head_start ?? null, "Start of a new 1-GPU job placed first in this queue"),
    ];
  }

  function workerSection(worker, days) {
    const origin = state.board.generated_at;
    const { lanes, unplaced } = workerLanes(worker, origin, days);
    const kind = kindBadge(worker.kind);
    const head = h("header", { class: "worker-head" },
      h("h3", { text: worker.name }), badge(kind.label, kind.tone), badge(worker.status, statusTone(worker.status)),
      worker.worker_update ? badge(updateHoldText(worker.worker_update), "warn") : null,
      h("span", { class: "muted", text: worker.group?.name ?? "" }));
    const rows = [];
    for (const lane of lanes) {
      const gpu = lane.gpu;
      const gb = nominalGb(gpu);
      const shown = laneDays(lane);
      rows.push(h("div", { class: "lane" },
        h("div", { class: "lane-label" },
          h("div", { class: "gpu-name", title: gpu.name ?? "" }, h("strong", { text: `GPU ${gpu.index}` }), ` ${trimGpuName(gpu.name)}`),
          h("div", { class: "muted small", text: gb == null ? "memory unknown" : `${gb} GB` }),
          runningCard(lane),
          queueChips(gpu)),
        h("div", { class: "lane-days" }, shown.map((day) => h("div", { class: "day-row" },
          day ? h("span", { class: "day-label", text: dayLabel(origin, day) }) : null,
          dayTrack(worker, lane, day, shown.at(-1)))))));
    }
    const waiting = unplaced.length ? h("div", { class: "unplaced" },
      h("span", { class: "muted small", text: unplacedLabel(worker) }),
      unplaced.map((job) => jobBlock(worker, job, null))) : null;
    return h("article", { class: "worker", "data-worker": worker.id }, head, waiting, rows);
  }

  function axis(days) {
    const origin = state.board.generated_at;
    const scale = h("div", { class: "axis-scale" }, h("span", { class: "axis-now", text: "now" }));
    for (const tick of timeTicks(origin)) {
      const label = h("span", { class: "axis-tick", text: tick.label });
      label.style.left = `${tick.x * 100}%`;
      scale.append(label);
    }
    return h("div", { class: "axis" }, h("div", { class: "axis-pad muted small", text: days > 1 ? `up to ${days} days` : "next 24 h" }), scale);
  }

  function setFilter(next) {
    state.filter = next;
    saveFilter(next);
    render();
  }

  /** The stored filter limited to GPU types present on the board (a stale type must not hide everything). */
  function activeFilter() {
    const types = gpuTypes(state.board.workers);
    return { ...state.filter, gpuTypes: state.filter.gpuTypes.filter((type) => types.includes(type)) };
  }

  function renderFilters() {
    const types = gpuTypes(state.board.workers);
    const selected = activeFilter().gpuTypes;
    const focused = document.activeElement?.dataset?.filter ?? null;
    const summaryText = !selected.length ? "All GPU types" : selected.length <= 2 ? selected.join(", ") : `${selected.length} GPU types`;
    const typeMenu = h("details", { class: "multi-select", open: state.typesOpen },
      h("summary", { "data-filter": "types", "aria-label": `GPU types: ${summaryText}` }, h("span", { text: summaryText })),
      h("div", { class: "multi-select-menu", role: "group", "aria-label": "GPU types" },
        types.map((type) => h("label", { class: "check" },
          h("input", {
            type: "checkbox", checked: selected.includes(type), "data-filter": `type:${type}`,
            onchange: () => setFilter({ ...state.filter, gpuTypes: toggleValue(selected, type) }),
          }), h("span", { text: type }))),
        selected.length ? h("button", {
          type: "button", class: "link", text: "Clear", "data-filter": "types-clear",
          onclick: () => setFilter({ ...state.filter, gpuTypes: [] }),
        }) : null));
    typeMenu.addEventListener("toggle", () => { state.typesOpen = typeMenu.open; });
    const vram = h("div", { class: "toggle-row", role: "group", "aria-label": "VRAM classes" },
      VRAM_CLASSES.map((cls) => h("button", {
        type: "button", class: "toggle", text: VRAM_LABELS[cls], "aria-pressed": String(state.filter.vram.includes(cls)),
        "data-filter": `vram:${cls}`,
        onclick: () => setFilter({ ...state.filter, vram: toggleValue(state.filter.vram, cls, VRAM_CLASSES) }),
      })));
    filters.replaceChildren(
      typeMenu, vram,
      h("span", { class: "legend" },
        h("span", { class: "legend-item running", text: "running" }),
        h("span", { class: "legend-item assumed", text: "≈ estimated" }),
        h("span", { class: "legend-item prio-high", text: "high priority" })));
    if (focused) filters.querySelector(`[data-filter="${CSS.escape(focused)}"]`)?.focus({ preventScroll: true });
  }

  function renderSummary() {
    const now = state.board.generated_at;
    const types = activeFilter().gpuTypes;
    const rows = queueSummary(state.board.workers, { gpuTypes: types }).map((entry) => h("tr", {},
      h("th", { scope: "row", text: VRAM_LABELS[entry.key] }),
      h("td", {}, entry.workers ? chip(entry.tail?.start ?? null, now, entry.tail?.assumed) : h("span", { class: "muted", text: "no GPUs" })),
      h("td", {}, entry.workers ? chip(entry.head?.start ?? null, now, entry.head?.assumed) : null),
      h("td", { class: "muted", text: entry.worker ?? "—" })));
    summary.replaceChildren(h("table", { class: "data-table summary-table" },
      h("thead", {}, h("tr", {}, ["VRAM class", "Shortest queue", "Priority", "Best worker"].map((text) => h("th", { text })))),
      h("tbody", {}, rows)));
  }

  function fitLabels() {
    const track = timeline.querySelector(".track");
    if (!track) return;
    const width = track.getBoundingClientRect().width;
    for (const block of timeline.querySelectorAll(".track .job")) {
      const fraction = parseFloat(block.style.width) / 100;
      const mode = labelMode(width * fraction, { full: block.dataset.full, short: block.dataset.short });
      const span = block.firstChild;
      span.textContent = mode === "full" ? block.dataset.full : mode === "short" ? block.dataset.short : "";
    }
  }

  function render() {
    if (!state.board) return;
    renderFilters();
    renderSummary();
    const workers = filterWorkers(state.board.workers, activeFilter());
    if (!workers.length) {
      timeline.replaceChildren(muted(state.board.workers.length ? "No GPUs match these filters." : "No workers to show."));
      return;
    }
    const days = dayCount(workers, state.board.generated_at);
    const focused = document.activeElement?.dataset?.job;
    timeline.replaceChildren(axis(days), ...workers.map((worker) => workerSection(worker, days)));
    fitLabels();
    if (focused) timeline.querySelector(`[data-job="${CSS.escape(focused)}"]`)?.focus({ preventScroll: true });
  }

  function flushRender(force = false) {
    if (busy()) return;
    if (state.pendingRender || force) {
      state.pendingRender = false;
      if (force) void refresh(true).catch(showError);
      else render();
    }
  }

  let resizeTimer = null;
  const onResize = () => { clearTimeout(resizeTimer); resizeTimer = setTimeout(() => { if (isCurrent()) fitLabels(); else removeEventListener("resize", onResize); }, 100); };
  addEventListener("resize", onResize);

  async function refresh(force = false) {
    if (!force && Date.now() - state.fetchedAt < REFRESH_MS - 500) return;
    const board = await api("/board");
    if (!isCurrent()) return;
    state.fetchedAt = Date.now();
    state.board = board;
    if (busy()) { state.pendingRender = true; return; }
    render();
  }
  return () => refresh(state.fetchedAt === 0);
}
