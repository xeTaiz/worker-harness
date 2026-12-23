// Public board and signed-in user pages.
import { query } from "./lib/api.js";
import { badge, button, copyBlock, copyText, field, form, h, muted, section, showNotice, table } from "./lib/dom.js";
import { formatDuration, formatTimestamp, nowSeconds, relativeTime } from "./lib/format.js";
import {
  forceUpdateWarning, installTokenView, isStoppable, jobOutcome, jobRuntime, jobStateText, jobTone,
  manualSetupCommands, partitionJobs, safeHttpUrl, setupTokenView, stateLabel, updateAllNotice, workerCard,
} from "./lib/models.js";
import { mountBoard } from "./lib/board-view.js";
import { startShell } from "./lib/shell.js";

const enc = encodeURIComponent;
const HOUR = 3600;

function stopButton(api, job, after) {
  return button("Stop", async () => {
    if (!confirm(`Stop job "${job.name}"?`)) return;
    await api(`/jobs/${enc(job.id)}/stop`, { method: "POST", body: { reason: "stopped from web" } });
    await after();
  }, { kind: "danger" });
}

function mountJobs({ api, view, isCurrent }) {
  const live = h("div", {}, muted("Loading jobs…"));
  const done = h("div");
  view.append(section("My running and queued jobs", live), section("My finished jobs", done));
  const refresh = async () => {
    const [jobs, workers] = await Promise.all([api(`/jobs${query({ limit: 200 })}`), api("/workers")]);
    if (!isCurrent()) return;
    const now = nowSeconds();
    const names = new Map(workers.map((worker) => [worker.id, worker.name]));
    const parts = partitionJobs(jobs);
    const link = (job) => h("a", { href: `#job/${enc(job.id)}`, text: job.name });
    live.replaceChildren(parts.live.length ? table(["Job", "Worker", "State", "Queue", "GPUs", "Runtime", ""], parts.live.map((job) => [
      link(job), names.get(job.worker_id) ?? job.worker_id, badge(jobStateText(job), jobTone(job.state)),
      job.queue_position == null ? "—" : String(job.queue_position), String(job.gpu_count), jobRuntime(job, now),
      isStoppable(job) ? stopButton(api, job, refresh) : "",
    ])) : muted("No live jobs."));
    done.replaceChildren(parts.done.length ? table(["Job", "Worker", "State", "Outcome", "Runtime", "Finished"], parts.done.map((job) => [
      link(job), names.get(job.worker_id) ?? job.worker_id, badge(stateLabel(job.state), jobTone(job.state)),
      jobOutcome(job), jobRuntime(job, now), relativeTime(job.finished_at, now),
    ])) : muted("No finished jobs."));
  };
  return refresh;
}

function mountJob({ api, view, arg, isCurrent }) {
  const detail = h("div", {}, muted("Loading job…"));
  const tail = field("Tail lines", "tail", { type: "number", value: 200, min: 1, max: 10000 });
  const follow = field("Follow", "follow", { type: "checkbox", value: true });
  const logs = h("pre", { class: "logs mono", text: "Loading logs…" });
  view.append(section("Job", detail), section("Logs", h("div", { class: "row" }, tail, follow), logs));
  let first = true;
  const refresh = async () => {
    const job = await api(`/jobs/${enc(arg)}`);
    if (!isCurrent()) return;
    const now = nowSeconds();
    detail.replaceChildren(
      h("h3", { text: job.name }),
      h("p", {}, badge(jobStateText(job), jobTone(job.state)), ` ${jobOutcome(job)}`),
      table(["Field", "Value"], [
        ["Worker", job.worker_id], ["GPUs", `${job.gpu_count} ${job.gpu_indices?.length ? `(${job.gpu_indices.join(",")})` : ""}`],
        ["Queue position", job.queue_position == null ? "—" : String(job.queue_position)],
        ["Expected", job.expected_seconds == null ? "unknown" : formatDuration(job.expected_seconds)],
        ["Created", formatTimestamp(job.created_at)], ["Started", formatTimestamp(job.started_at)],
        ["Runtime", jobRuntime(job, now)], ["Working directory", job.cwd ?? "—"],
      ]),
      h("pre", { class: "mono", text: job.command }),
      isStoppable(job) ? stopButton(api, job, refresh) : null);
    if (first || follow.querySelector("input").checked) {
      const lines = Math.max(1, Math.min(10000, Number(tail.querySelector("input").value) || 200));
      const result = await api(`/jobs/${enc(arg)}/logs${query({ tail: lines })}`);
      if (!isCurrent()) return;
      logs.textContent = (result.truncated ? "… earlier output omitted\n" : "") + (result.lines.join("\n") || "No output yet.");
      first = false;
    }
  };
  return refresh;
}

function updateButtons(card, { api, refresh }) {
  const path = `/workers/${enc(card.id)}`;
  const request = async (force) => {
    await api(`${path}/update`, { method: "POST", body: { force } });
    await refresh();
  };
  return [
    card.updateActions.request ? button("Update", () => request(false)) : null,
    card.updateActions.force ? button("Force update", async () => {
      if (confirm(forceUpdateWarning(await api(path)))) await request(true);
    }, { kind: "danger" }) : null,
    card.updateActions.cancel ? button("Cancel update", async () => {
      await api(`${path}/update`, { method: "DELETE" });
      await refresh();
    }) : null,
  ];
}

function workerArticle(card, { api, refresh, isAdmin }) {
  const poolInfo = [];
  if (card.isPool) {
    poolInfo.push(card.poolEnabled ? "Pool: enabled" : "Pool: disabled");
    if (card.ownerActive) poolInfo.push("Owner active (paused)");
    if (card.memoryLimitMb > 0) poolInfo.push(`RAM limit: ${Math.round(card.memoryLimitMb / 1024)} GB`);
  }
  const poolToggle = card.isOwnedPool
    ? button(card.poolEnabled ? "Disable pool" : "Enable pool", async () => {
        await api(`/workers/${enc(card.id)}/pool`, { method: "PATCH", body: { enabled: !card.poolEnabled } });
        await refresh();
      }, { kind: card.poolEnabled ? "danger" : "primary" })
    : null;
  return h("article", { class: "card" },
    h("header", { class: "card-head" },
      h("h3", { text: card.name }), badge(card.kind.label, card.kind.tone),
      badge(card.status, card.statusTone), h("span", { class: "muted", text: card.group }),
      poolToggle, isAdmin ? updateButtons(card, { api, refresh }) : null),
    h("p", { class: "muted", text: `${card.gpus} · ${card.cpu} · RAM ${card.ram} · heartbeat ${card.heartbeat}` }),
    poolInfo.length ? h("p", { class: "muted", text: poolInfo.join(" · ") }) : null,
    card.revision ? h("p", { class: "muted" }, "Image revision ", h("code", { text: card.revision })) : null,
    card.update ? h("p", { class: card.updateFailed ? "warning" : "muted", text: card.update }) : null,
    card.healthReasons.length ? h("ul", { class: "warning" }, card.healthReasons.map((reason) => h("li", { text: reason }))) : null,
    card.missingStorages.length ? h("p", { class: "warning", text: `Missing storages: ${card.missingStorages.join(", ")}` }) : null,
    card.storages.length ? table(["Storage", "Path", "Write"], card.storages.map((storage) => [
      storage.name,
      storage.pathOk ? storage.path : h("div", {}, h("code", { text: storage.path }), badge(storage.pathProblem, "bad")),
      storage.writeVerified,
    ])) : null,
    card.localVolumes.length ? table(["Local disk", "Path", "Free"], card.localVolumes.map((volume) => [
      volume.name, volume.path, volume.free,
    ])) : null,
    card.overlay ? h("p", { class: card.overlayTemporary ? "warning" : "muted", text: `Root filesystem: ${card.overlay}` }) : null,
    card.cachePath ? h("p", { class: "muted" }, "~/.cache → ", h("code", { text: card.cachePath })) : null,
    card.homeMounts.length ? h("p", { class: "muted", text: `Home folders: ${card.homeMounts.join(", ")}` }) : null);
}

function mountWorkers({ api, view, session, isCurrent }) {
  const list = h("div", { class: "cards" }, muted("Loading workers…"));
  const isAdmin = session.user.is_admin;
  const updateAll = isAdmin ? h("div", { class: "row" }, button("Update all workers", async () => {
    if (!confirm("Update all workers? Each one starts no new jobs until it is updated, and updates once nothing runs on it.")) return;
    const result = await api("/workers/update", { method: "POST" });
    await refresh();
    showNotice(updateAllNotice(result));
  })) : null;
  view.append(section("Workers I can use", updateAll, list));
  const refresh = async () => {
    const workers = await api("/workers");
    if (!isCurrent()) return;
    const now = nowSeconds();
    const cards = workers.map((worker) => workerArticle(workerCard(worker, now), { api, refresh, isAdmin }));
    list.replaceChildren(...(cards.length ? cards : [muted("No visible workers.")]));
  };
  return refresh;
}

function mountGetStarted({ api, view }) {
  const result = h("div");
  view.append(section("Get started",
    muted("One command sets up this computer: it stores a new API key in ~/.config/agent-secrets/worker-harness.api-key, installs the OMP extension (tools wh_read and wh_dispatch) if omp is installed, registers the MCP server with Claude Code if claude is installed and, if you tick the box, installs this machine as your personal worker. Rerunning it updates instead of duplicating."),

    form([
      field("Also set up this machine as my personal worker", "worker", { type: "checkbox" }),
      field("Share idle GPU with my groups (preemptible pool)", "pool", { type: "checkbox", value: true }),
    ],
      "Create setup command", async (values) => {
        const body = { worker: values.worker ? "persistent" : "none", pool: Boolean(values.pool) };
        const token = setupTokenView(await api("/setup-tokens", { method: "POST", body }), nowSeconds());
        result.replaceChildren(
          h("p", { text: `Sets up: ${token.includes}. Single use, ${token.expires}.` }),
          copyBlock(token.command, { warning: "Paste it into a terminal on the machine to set up, as your own user. Anyone with this command gets an API key for your account until it is used or expires." }),
          muted("Afterwards: start omp and ask for your workers, or run `claude mcp list` and look for worker-harness."));
      }),
    result));
  view.append(h("details", { class: "panel" },
    h("summary", { text: "Advanced: separate worker install and manual client setup" }),
    personalWorkerInstall(api),
    h("h3", { text: "Manual client setup" }),
    muted("Create a key under API keys, then run these commands (needs bun for the MCP server):"),
    copyBlock(manualSetupCommands(location.origin).join("\n"))));
  return null;
}

function personalWorkerInstall(api) {
  const result = h("div");
  const kind = field("Kind", "kind", { choices: [["persistent", "Persistent (systemd user service)"], ["ephemeral", "Ephemeral (one lease on this host)"]] });
  const poolField = field("Share idle GPU with my groups (preemptible pool)", "pool", { type: "checkbox", value: true });
  const leaseFields = h("div", { class: "form-grid nested" },
    field("Lease name", "lease_name", { value: "local" }),
    field("GPUs", "gpu_count", { type: "number", value: 0, min: 0 }),
    field("Walltime (hours)", "walltime_hours", { type: "number", value: 8, min: 0.25, step: 0.25 }));
  const syncKind = () => {
    const isEphemeral = kind.querySelector("select").value === "ephemeral";
    leaseFields.hidden = !isEphemeral;
    poolField.hidden = isEphemeral;
  };
  kind.querySelector("select").addEventListener("change", syncKind);
  syncKind();
  return h("div", {},
    h("h3", { text: "Install a personal worker" }),
    muted("Run the command as the user that should own the worker. Only you (and admins) see personal and ephemeral workers."),
    form([kind, field("Token valid for (minutes)", "ttl_minutes", { type: "number", value: 60, min: 5 }), poolField, leaseFields],
      "Create install command", async (values) => {
        const body = { kind: values.kind, ttl_seconds: Math.round(Number(values.ttl_minutes) * 60) };
        if (values.kind === "ephemeral") {
          body.lease = {
            name: values.lease_name, launcher: "local", gpu_count: Number(values.gpu_count),
            walltime_seconds: Math.round(Number(values.walltime_hours) * HOUR),
          };
        } else {
          body.pool = Boolean(values.pool);
        }
        const token = installTokenView(await api("/workers/personal/install-tokens", { method: "POST", body }), nowSeconds());
        result.replaceChildren(h("p", { text: `${token.kind} installer, ${token.expires}` }),
          copyBlock(token.command, { warning: "Anyone with this command can join a worker to your personal group until it expires." }));
      }),
    result);
}

function workerChoices(workers) {
  return [["", "Choose a worker"], ...workers.map((worker) => [worker.id, `${worker.name} (${worker.status})`])];
}

/**
 * Each tunnel lives on its own origin; the browser logs in there through a
 * one-time ticket URL. The tab is opened synchronously inside the click so popup
 * blockers allow it, then pointed at the ticket once the server answers.
 */
function openTunnelButton(api, tunnelId) {
  return button("Open", async () => {
    const win = window.open("", "_blank");
    if (!win) throw new Error("The browser blocked the new tab; allow pop-ups for this site.");
    win.opener = null;
    try {
      const ticket = await api(`/tunnels/${enc(tunnelId)}/ticket`, { method: "POST" });
      const href = safeHttpUrl(ticket.url, location.origin);
      if (!href) throw new Error("The server returned an invalid tunnel URL.");
      win.location.href = href;
    } catch (error) {
      win.close();
      throw error;
    }
  });
}

async function mountServices({ api, view, isCurrent }) {
  const workers = await api("/workers");
  const tunnels = h("div", {}, muted("Loading tunnels…"));
  const notebooks = h("div", {}, muted("Loading notebooks…"));
  const names = new Map(workers.map((worker) => [worker.id, worker.name]));
  const refresh = async () => {
    const [tunnelList, notebookList] = await Promise.all([api("/tunnels"), api("/notebooks")]);
    if (!isCurrent()) return;
    const now = nowSeconds();
    tunnels.replaceChildren(tunnelList.length ? table(["Name", "Worker", "Port", "Origin", "Created", ""], tunnelList.map((tunnel) => [
      tunnel.name, names.get(tunnel.worker_id) ?? tunnel.worker_id, String(tunnel.remote_port), h("code", { text: tunnel.origin }),
      relativeTime(tunnel.created_at, now),
      h("div", { class: "row" }, openTunnelButton(api, tunnel.id), button("Remove", async () => {
        if (!confirm(`Remove tunnel "${tunnel.name}"?`)) return;
        await api(`/tunnels/${enc(tunnel.id)}`, { method: "DELETE" });
        await refresh();
      }, { kind: "danger" })),
    ])) : muted("No tunnels."));
    notebooks.replaceChildren(notebookList.length ? table(["Notebook", "Worker", "State", "Origin", ""], notebookList.map((notebook) => [
      notebook.id.slice(0, 8), names.get(notebook.worker_id) ?? notebook.worker_id, notebook.state,
      notebook.origin ? h("code", { text: notebook.origin }) : "tunnel gone",
      h("div", { class: "row" },
        notebook.tunnel_id ? openTunnelButton(api, notebook.tunnel_id) : null,
        button("Copy token", async () => {
          await copyText(notebook.marimo_token);
          showNotice("marimo token copied.");
        }),
        button("Stop", async () => {
          if (!confirm("Stop this notebook?")) return;
          await api(`/notebooks/${enc(notebook.id)}`, { method: "DELETE" });
          await refresh();
        }, { kind: "danger" })),
    ])) : muted("No notebooks."));
  };
  view.append(
    section("Tunnels",
      muted("HTTP/WebSocket proxy to a port on a worker, served on its own origin. Only you can open it; agents call the origin with your API key as a Bearer token."),
      form([
        field("Worker", "worker_id", { required: true, choices: workerChoices(workers) }),
        field("Worker port", "remote_port", { type: "number", required: true, min: 1, max: 65535 }),
        field("Name", "name", { required: true, maxlength: 80 }),
      ], "Create tunnel", async (values, element) => {
        await api("/tunnels", { method: "POST", body: { ...values, remote_port: Number(values.remote_port) } });
        element.reset();
        await refresh();
      }),
      tunnels),
    section("Marimo notebooks",
      muted("Runs marimo as a CPU job behind its own tunnel. marimo asks for its own password: use Copy token."),
      form([
        field("Worker", "worker_id", { required: true, choices: workerChoices(workers) }),
        field("Working directory", "cwd", { required: true }),
        field("Notebook path (optional)", "notebook_path"),
      ], "Start notebook", async (values, element) => {
        const body = { worker_id: values.worker_id, cwd: values.cwd };
        if (values.notebook_path) body.notebook_path = values.notebook_path;
        await api("/notebooks", { method: "POST", body });
        element.reset();
        await refresh();
      }),
      notebooks));
  return refresh;
}

function mountKeys({ api, view, isCurrent }) {
  const issued = h("div");
  const list = h("div", {}, muted("Loading keys…"));
  const refresh = async () => {
    const keys = await api("/auth/keys");
    if (!isCurrent()) return;
    const now = nowSeconds();
    list.replaceChildren(keys.length ? table(["Label", "Prefix", "Created", "Last used", "State", ""], keys.map((key) => [
      key.label, h("code", { text: key.prefix }), relativeTime(key.created_at, now), relativeTime(key.last_used_at, now),
      key.revoked_at ? `revoked ${relativeTime(key.revoked_at, now)}` : "active",
      key.revoked_at ? "" : button("Revoke", async () => {
        if (!confirm(`Revoke key "${key.label}"?`)) return;
        await api(`/auth/keys/${enc(key.id)}`, { method: "DELETE" });
        await refresh();
      }, { kind: "danger" }),
    ])) : muted("No API keys."));
  };
  view.append(section("API keys",
    muted("Keys authenticate the extension, MCP server and scripts. Administration needs a browser session."),
    form([field("Label", "label", { required: true, maxlength: 80 })], "Create key", async (values, element) => {
      const created = await api("/auth/keys", { method: "POST", body: { label: values.label } });
      element.reset();
      issued.replaceChildren(copyBlock(created.token, { warning: "Copy this key now. It is shown only once." }),
        button("Dismiss", () => issued.replaceChildren()));
      await refresh();
    }),
    issued, list));
  return refresh;
}

function mountAccount({ api, view, session }) {
  view.append(section("Change password",
    muted("Changing the password signs out every browser session. API keys stay valid."),
    form([
      field("Current password", "current_password", { type: "password", required: true, autocomplete: "current-password" }),
      field("New password", "new_password", { type: "password", required: true, minlength: 12, maxlength: 1024, autocomplete: "new-password" }),
    ], "Change password", async (values, element) => {
      try {
        await api("/auth/password", { method: "POST", body: values });
      } finally { element.reset(); }
      session.clear();
    })));
  return null;
}

startShell({
  fallback: "board",
  signedInFallback: "jobs",
  routes: {
    board: { label: "Board", auth: "public", mount: mountBoard },
    start: { label: "Get started", auth: "user", mount: mountGetStarted },
    jobs: { label: "My jobs", auth: "user", mount: mountJobs },
    job: { auth: "user", mount: mountJob },
    workers: { label: "Workers", auth: "user", mount: mountWorkers },
    services: { label: "Tunnels & notebooks", auth: "user", mount: mountServices },
    keys: { label: "API keys", auth: "user", mount: mountKeys },
    account: { label: "Account", auth: "user", mount: mountAccount },
  },
});

if ("serviceWorker" in navigator) navigator.serviceWorker.register("/sw.js").catch(() => {});
