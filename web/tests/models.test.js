import { describe, expect, test } from "bun:test";
import {
  forceUpdateWarning, installTokenView, isStoppable, manualSetupCommands, notebookCommand, setupTokenView, jobOutcome, jobRuntime, jobStateText, partitionJobs,
  shellQuote, storageMarkerCommand, STORAGE_NAME_PATTERN, storagesJsonEntry, updateAllNotice, USERNAME_MAX_LENGTH, USERNAME_PATTERN, verificationSummary, workerCard,
} from "../lib/models.js";

const now = 10_000;

describe("workerCard", () => {
  const worker = {
    id: "w", name: "gpu1", kind: "personal", group: { id: "g", name: "personal-ana", kind: "personal" },
    status: "degraded", health_reasons: ["missing storage scratch"], machine_id_hash: "h",
    gpus: [
      { busy: true, allocated_job_id: null, usable: false },
      { busy: false, allocated_job_id: "j", usable: false },
      { busy: null, allocated_job_id: null, usable: false },
      { busy: false, allocated_job_id: null, usable: true },
    ],
    cpu: { cores: 16, load1: 2.5, used_percent: 10 }, ram: { total_gb: 64, used_gb: 12 },
    storages: [
      { storage_id: "s1", name: "data", path: "/data/data", write_verified_at: now - 120, path_ok: true, path_error: null },
      { storage_id: "s2", name: "ibex_c2324", path: "/data/ibex-c2324", write_verified_at: null, path_ok: false,
        path_error: "storage ibex_c2324 at /data/ibex-c2324, expected /data/ibex_c2324" },
    ],
    missing_storages: [{ id: "s3", name: "scratch", description: "", container_path: "/data/scratch", marker: ".wh-storage" }],
    lease: null, last_heartbeat: now - 30,
  };

  test("health, storages and GPU use", () => {
    const card = workerCard(worker, now);
    expect(card.kind.label).toBe("Personal");
    expect(card.statusTone).toBe("warn");
    expect(card.healthReasons).toEqual(["missing storage scratch"]);
    expect(card.missingStorages).toEqual(["scratch"]);
    expect(card.storages.map((storage) => storage.writeVerified)).toEqual(["verified 2m ago", "not verified"]);
    expect(card.gpus).toBe("1/4 GPUs free");
    expect(card.cpu).toBe("16 cores · load 2.5");
    expect(card.ram).toBe("12/64 GB");
    expect(card.heartbeat).toBe("30s ago");
  });

  test("storages at a non-canonical path carry their own problem", () => {
    const card = workerCard(worker, now);
    expect(card.storages.map((storage) => [storage.pathOk, storage.pathProblem])).toEqual([
      [true, ""],
      [false, "storage ibex_c2324 at /data/ibex-c2324, expected /data/ibex_c2324"],
    ]);
  });

  test("worker that never reported", () => {
    const card = workerCard({ ...worker, gpus: [], cpu: null, ram: null, last_heartbeat: null, status: "offline" }, now);
    expect(card.gpus).toBe("no GPUs");
    expect(card.cpu).toBe("no data yet");
    expect(card.ram).toBe("no data yet");
    expect(card.heartbeat).toBe("no data yet");
    expect(card.statusTone).toBe("bad");
  });

  test("reserved worker with null telemetry fields never prints null", () => {
    const card = workerCard({
      ...worker,
      gpus: [{ busy: null, allocated_job_id: null, usable: null, utilization_percent: null }],
      cpu: { cores: null, load1: null, used_percent: null }, ram: { total_gb: null, used_gb: null }, last_heartbeat: null,
    }, now);
    expect(card.gpus).toBe("0/1 GPUs free");
    expect(card.cpu).toBe("no data yet");
    expect(card.ram).toBe("no data yet");
    expect(JSON.stringify(card)).not.toContain("null");
  });

  test("container environment: local disks, cache, overlay, home folders", () => {
    const card = workerCard({
      ...worker,
      local_volumes: [
        { name: "nvme", path: "/local/nvme", total_gb: 1800, free_gb: 1200.4 },
        { name: "scratch", path: "/local/scratch", total_gb: null, free_gb: null },
      ],
      cache_path: "/data/datawaha/.wh-cache/gpu1",
      overlay: { kind: "dir", size_mb: 20480, free_mb: 19456 },
      home_mounts: ["Work"],
    }, now);
    expect(card.localVolumes).toEqual([
      { name: "nvme", path: "/local/nvme", free: "1200/1800 GB free" },
      { name: "scratch", path: "/local/scratch", free: "no data yet" },
    ]);
    expect(card.cachePath).toBe("/data/datawaha/.wh-cache/gpu1");
    expect(card.overlay).toBe("persistent overlay directory (19.0 GB free of 20.0 GB)");
    expect(card.overlayTemporary).toBe(false);
    expect(card.homeMounts).toEqual(["~/Work"]);
    const tmpfs = workerCard({ ...worker, overlay: { kind: "tmpfs", size_mb: null, free_mb: null } }, now);
    expect(tmpfs.overlay).toBe("temporary overlay (system changes lost on restart)");
    expect(tmpfs.overlayTemporary).toBe(true);
  });

  test("older daemons without environment fields render nothing", () => {
    const card = workerCard(worker, now);
    expect([card.localVolumes, card.cachePath, card.overlay, card.homeMounts]).toEqual([[], "", "", []]);
    expect(JSON.stringify(card)).not.toContain("undefined");
  });
});

describe("worker updates", () => {
  const worker = {
    id: "w", name: "gpu1", kind: "shared", status: "online", image_revision: `${"0123456789abcdef".repeat(2)}01234567-dirty`,
    update_supported: true, activity: { jobs: 2, sessions: 1 }, update: null,
  };
  const card = (update, overrides = {}) => workerCard({ ...worker, ...overrides, update }, now);

  test("revision and state are readable", () => {
    expect(card(null).revision).toBe("0123456789ab-dirty");
    expect(card(null, { image_revision: null }).revision).toBe("");
    expect(card(null).update).toBe("");
    expect(card({ state: "waiting", message: "waits for 2 jobs to end" }).update).toBe("Update waits for 2 jobs to end");
    expect(card({ state: "installing", message: null }).update).toBe("Installing update");
    const succeeded = card({ state: "succeeded", message: null, finished_at: now - 120 });
    expect([succeeded.update, succeeded.updateFailed]).toEqual(["Updated 2m ago", false]);
    const failed = card({ state: "failed", message: "download failed", finished_at: now - 120 });
    expect([failed.update, failed.updateFailed]).toEqual(["Update failed 2m ago: download failed", true]);
  });

  test("only possible actions are offered", () => {
    const actions = (update, overrides) => {
      const { request, force, cancel } = card(update, overrides).updateActions;
      return [request && "request", force && "force", cancel && "cancel"].filter(Boolean);
    };
    expect(actions(null)).toEqual(["request", "force"]);
    expect(actions({ state: "failed", finished_at: now })).toEqual(["request", "force"]);
    expect(actions({ state: "waiting", force: false })).toEqual(["force", "cancel"]);
    expect(actions({ state: "waiting", force: true })).toEqual(["cancel"]);
    expect(actions({ state: "installing", force: false })).toEqual([]);
    expect(actions(null, { update_supported: false })).toEqual(["request"]); // answers with the one-time command
    expect(actions(null, { update_supported: false, kind: "ephemeral" })).toEqual([]);
  });

  test("the confirmation of a forced update names what it ends", () => {
    expect(forceUpdateWarning(worker)).toBe("Update gpu1 without waiting? The restart ends 2 jobs and 1 session running on it.");
    expect(forceUpdateWarning({ ...worker, activity: { jobs: 1, sessions: null } })).toContain("1 job and an unknown number of sessions");
  });

  test("updating all names the workers that need the command", () => {
    const command = "curl -fsSL https://wh.example/worker-update.sh | bash";
    expect(updateAllNotice({ requested: [{ name: "a" }], unsupported: [], command })).toBe("Update requested for 1 worker.");
    expect(updateAllNotice({ requested: [], unsupported: [{ name: "a" }, { name: "b" }], command }).split("\n")).toEqual([
      "Update requested for 0 workers.", "Not updatable remotely yet: a, b. Run this once on each host:", command,
    ]);
  });

  test("a held job says what it waits for", () => {
    expect(jobStateText({ state: "queued", worker_update: "waiting" })).toBe("queued · worker waits for an update");
    expect(jobStateText({ state: "waiting_for_worker", worker_update: null })).toBe("waiting for worker");
  });
});

describe("jobs", () => {
  test("only non-terminal jobs are stoppable", () => {
    expect(["queued", "starting", "running", "waiting_for_worker"].every((state) => isStoppable({ state }))).toBe(true);
    expect(["stopping", "finished", "failed", "stopped"].some((state) => isStoppable({ state }))).toBe(false);
  });

  test("partition orders live by creation and history by finish", () => {
    const jobs = [
      { id: "old", state: "running", created_at: 1 },
      { id: "f1", state: "finished", created_at: 2, finished_at: 50 },
      { id: "new", state: "queued", created_at: 9 },
      { id: "f2", state: "failed", created_at: 3, finished_at: 90 },
    ];
    const { live, done } = partitionJobs(jobs);
    expect(live.map((job) => job.id)).toEqual(["new", "old"]);
    expect(done.map((job) => job.id)).toEqual(["f2", "f1"]);
  });

  test("runtime uses now for running jobs", () => {
    expect(jobRuntime({ started_at: null }, now)).toBe("—");
    expect(jobRuntime({ started_at: now - 90, finished_at: null }, now)).toBe("1m 30s");
    expect(jobRuntime({ started_at: 0, finished_at: 3600 }, now)).toBe("1h");
  });

  test("outcome prefers stop reason, then exit code", () => {
    expect(jobOutcome({ state: "stopped", stop_reason: "user", exit_code: 143 })).toBe("stopped: user");
    expect(jobOutcome({ state: "failed", exit_code: 2 })).toBe("exit 2");
    expect(jobOutcome({ state: "failed", exit_code: null })).toBe("failed");
    expect(jobOutcome({ state: "running", exit_code: null })).toBe("—");
  });
});

describe("username policy", () => {
  test("matches the server's 2–32 lowercase/digit/hyphen rule", () => {
    const valid = (name) => new RegExp(`^(?:${USERNAME_PATTERN})$`, "v").test(name) && name.length <= USERNAME_MAX_LENGTH;
    expect(["ana", "a1", "build-bot", "0x", `a${"b".repeat(31)}`].every(valid)).toBe(true);
    expect(["a", "ana_b", "-ana", "Ana", `a${"b".repeat(32)}`].some(valid)).toBe(false);
  });
});

describe("notebookCommand", () => {
  test("names the worker and port, quoted for the shell", () => {
    expect(notebookCommand({ state: "running", remote_port: 2718 }, "gpu-box")).toBe("wh tunnel gpu-box 2718");
    expect(notebookCommand({ state: "starting", remote_port: 2718 }, "Ana's box")).toBe(`wh tunnel 'Ana'\\''s box' 2718`);
  });

  test("is absent for an unknown port and for an ended notebook", () => {
    expect(notebookCommand({ state: "running", remote_port: null }, "gpu-box")).toBeNull();
    expect(notebookCommand({ state: "stopped", remote_port: 2718 }, "gpu-box")).toBeNull();
    expect(notebookCommand({ state: "failed", remote_port: 2718 }, "gpu-box")).toBeNull();
  });
});

describe("storage markers", () => {
  const id = "0b4c6f0e-6f4e-4c3e-9a5e-1d7f2b8c9a01";
  test("command with and without a root", () => {
    expect(storageMarkerCommand(id, "/mnt/share/")).toBe(`echo ${id} > /mnt/share/.wh-storage`);
    expect(storageMarkerCommand(id, "  ")).toBe(`echo ${id} > <root>/.wh-storage`);
  });

  test("roots with shell metacharacters are quoted", () => {
    expect(storageMarkerCommand(id, "/mnt/my share")).toBe(`echo ${id} > '/mnt/my share/.wh-storage'`);
    expect(shellQuote("it's; rm -rf /")).toBe(`'it'\\''s; rm -rf /'`);
  });
});

describe("verificationSummary", () => {
  test("all workers verified", () => {
    const summary = verificationSummary({
      storage_id: "s", writer: { worker_id: "a", worker_name: "a", path: "/data/x" },
      results: [
        { worker_id: "a", worker_name: "a", path: "/data/x", role: "writer", ok: true },
        { worker_id: "b", worker_name: "b", path: "/data/x", role: "reader", ok: true },
      ],
    });
    expect(summary.ok).toBe(true);
    expect(summary.verdict).toBe("All 2 workers verified.");
  });

  test("failures are counted and explained", () => {
    const summary = verificationSummary({
      writer: { worker_id: "a" },
      results: [
        { worker_id: "a", role: "writer", ok: true },
        { worker_id: "b", worker_name: "b", role: "reader", ok: false, error: null },
        { worker_id: "c", worker_name: "c", role: "reader", ok: false, error: "timeout" },
      ],
    });
    expect(summary.ok).toBe(false);
    expect(summary.verdict).toBe("2 of 3 workers failed verification.");
    expect(summary.rows.map((row) => row.detail)).toEqual(["payload seen", "payload not seen", "timeout"]);
    expect(summary.rows[0].worker).toBe("a");
  });

  test("no writer means nothing could be verified", () => {
    const summary = verificationSummary({ writer: null, results: [] });
    expect(summary.ok).toBe(false);
    expect(summary.verdict).toBe("No online worker reports this storage.");
  });
});

describe("installTokenView", () => {
  test("expiry", () => {
    const token = { token: "t", command: "curl -fsSL https://wh.example/install/t | bash", expires_at: now + 3600, kind: "persistent", group_id: "g" };
    expect(installTokenView(token, now)).toEqual({ command: token.command, kind: "persistent", expires: "expires in 1h" });
    expect(installTokenView({ ...token, expires_at: now }, now).expires).toBe("expired");
  });
});

describe("setupTokenView", () => {
  const token = { token: "t", command: "curl -fsSL https://wh.example/setup/t | bash", expires_at: now + 3600, worker: "none" };

  test("shows the one command, its expiry and what it sets up", () => {
    expect(setupTokenView(token, now)).toEqual({
      command: "curl -fsSL https://wh.example/setup/t | bash",
      expires: "expires in 1h",
      includes: "API key, OMP extension and Claude Code MCP server",
    });
    expect(setupTokenView({ ...token, expires_at: now }, now).expires).toBe("expired");
  });

  test("mentions the personal worker when requested", () => {
    expect(setupTokenView({ ...token, worker: "persistent" }, now).includes).toContain("personal worker");
  });
});

describe("manualSetupCommands", () => {
  test("write the client config for this origin and register both clients", () => {
    const commands = manualSetupCommands("https://wh.example");
    expect(commands.join("\n")).toContain("worker-harness.api-key");
    expect(commands.join("\n")).toContain("AGENT_SECRETS_DIR");
    expect(commands).toContain(`printf '{"orchestrator_url": %s}\\n' '"https://wh.example"' > ~/.config/worker-harness/config.json`);
    expect(commands).toContain("omp plugin install github:xeTaiz/worker-harness");
    expect(commands.some((command) => command.startsWith("claude mcp add -s user worker-harness -- bun --no-env-file --config=/dev/null "))).toBe(true);
    expect(commands.join("\n")).not.toContain("whk_");
  });
});

describe("storage names and storages.json", () => {
  test("the name pattern matches the server rule", () => {
    const re = new RegExp(`^(?:${STORAGE_NAME_PATTERN})$`, "v");
    expect(["ibex_c2324", "data", "a-b_c", "0"].every((name) => re.test(name))).toBe(true);
    expect(["Data", "_x", "-x", "a.b", "", "a".repeat(65)].some((name) => re.test(name))).toBe(false);
  });

  test("storages.json entry uses the storage name and the host path", () => {
    expect(storagesJsonEntry("ibex_c2324", "")).toBe('{"name":"ibex_c2324","host_path":"/abs/path"}');
    expect(storagesJsonEntry("ibex_c2324", " /mnt/ibex/ ")).toBe('{"name":"ibex_c2324","host_path":"/mnt/ibex"}');
  });

  test("verification lists non-canonical workers as skipped", () => {
    const summary = verificationSummary({
      writer: null,
      results: [{ worker_id: "p", worker_name: "laptop", path: "/data/ibex-c2324", role: "skipped", ok: false, error: "non-canonical path /data/ibex-c2324" }],
    });
    expect(summary.ok).toBe(false);
    expect(summary.verdict).toBe("No online worker reports this storage at its canonical path.");
    expect(summary.rows[0].detail).toBe("non-canonical path /data/ibex-c2324");
  });
});
