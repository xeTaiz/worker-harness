import { expect, test } from "bun:test";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { spawn } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { JobCreate, JobView } from "../../src/types.ts";
import { compareMarkers, verifyStorageMappings, verifyStorageMarkers } from "../../src/slurm/storage.ts";
import type { SlurmTransport } from "../../src/slurm/ssh.ts";
import { ARCHIVE_ID, personalWorker, STORAGE_ID } from "./fixtures.ts";

/** Runs helper scripts locally with python3: the login node's filesystem is a tmp dir. */
const localTransport: SlurmTransport = (_connection, script, stdin = "") => runBash(script, stdin);

function runBash(script: string, stdin = ""): Promise<string> {
  const { promise, resolve, reject } = Promise.withResolvers<string>();
  const child = spawn("/bin/bash", ["-c", script]);
  let stdout = "", stderr = "";
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  child.on("close", (code) => code === 0 ? resolve(stdout) : reject(new Error(stderr || `exit ${code}`)));
  child.stdin.end(stdin);
  return promise;
}

async function share(marker?: string): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "wh-share-"));
  if (marker !== undefined) await writeFile(join(root, ".wh-storage"), marker + "\n");
  return root;
}

test("marker comparison: match, mismatch, missing marker, storage not on a personal worker", () => {
  const workers = [personalWorker([{ storage_id: STORAGE_ID, path: "/data/research" }])];
  const mappings = [
    { storage_id: STORAGE_ID, shared_root: "/c/research" },
    { storage_id: ARCHIVE_ID, shared_root: "/c/wrong" },
    { storage_id: ARCHIVE_ID, shared_root: "/c/none" },
  ];
  const checks = compareMarkers(mappings, { "/c/research": STORAGE_ID, "/c/wrong": STORAGE_ID, "/c/none": null }, workers);
  expect(checks.map((check) => check.status)).toEqual(["match", "mismatch", "missing_marker"]);
  expect(checks[0]!.worker).toEqual({ id: "pw-1", name: "laptop", path: "/data/research" });
  const absent = compareMarkers([{ storage_id: ARCHIVE_ID, shared_root: "/c/a" }], { "/c/a": ARCHIVE_ID }, workers);
  expect(absent[0]!.status).toBe("not_on_personal_worker");
});

test("only the caller's online personal workers count as storage evidence", () => {
  const mapping = [{ storage_id: STORAGE_ID, shared_root: "/c/r" }];
  const markers = { "/c/r": STORAGE_ID };
  const shared = personalWorker([{ storage_id: STORAGE_ID, path: "/data/r" }], { kind: "shared" });
  const offline = personalWorker([{ storage_id: STORAGE_ID, path: "/data/r" }], { status: "offline" });
  expect(compareMarkers(mapping, markers, [shared, offline])[0]!.status).toBe("not_on_personal_worker");
});

test("login-node marker read uses the real helper: first line only, missing file is null", async () => {
  const good = await share(STORAGE_ID), wrong = await share(ARCHIVE_ID), none = await share();
  try {
    const api = { listWorkers: async () => [personalWorker([{ storage_id: STORAGE_ID, path: "/data/research" }, { storage_id: ARCHIVE_ID, path: "/data/archive" }])] };
    const checks = await verifyStorageMarkers({ ssh_host: "login" }, [{ storage_id: STORAGE_ID, shared_root: good }], { api, transport: localTransport });
    expect(checks[0]!.status).toBe("match");
    const failure = await verifyStorageMarkers({ ssh_host: "login" }, [
      { storage_id: STORAGE_ID, shared_root: wrong },
      { storage_id: STORAGE_ID, shared_root: none },
    ], { api, transport: localTransport }).catch((error: unknown) => error);
    expect(failure).toMatchObject({ code: "STORAGE_NOT_VERIFIED" });
    expect(String(failure)).toContain(`login-node marker ${ARCHIVE_ID} differs`);
    expect(String(failure)).toContain("no readable .wh-storage marker");
  } finally {
    for (const root of [good, wrong, none]) await rm(root, { recursive: true, force: true });
  }
});

function job(state: JobView["state"], exit_code: number | null): JobView {
  return {
    id: "probe-job", worker_id: "pw-1", owner: { id: "u1", username: "alice" }, name: "probe", command: "", cwd: null,
    gpu_count: 0, gpus: null, min_vram_gb: null, min_ram_gb: null, min_cpus: null, gpu_indices: [], state, queue_position: null, priority: "normal", expected_seconds: null, submission_key: null,
    created_at: 1, started_at: 1, finished_at: null, exit_code, stop_reason: null, lease_id: null, worker_offline_since: null,
  };
}

/** Fake personal worker: runs the probe job's command with its mount path mapped to a tmp directory. */
function fakeWorkerApi(mountPath: string, hostPath: string, outcome: "finished" | "failed" = "finished") {
  const jobs: JobCreate[] = [];
  return {
    jobs,
    listWorkers: async () => [personalWorker([{ storage_id: STORAGE_ID, path: mountPath }])],
    createJob: async (body: JobCreate): Promise<JobView> => {
      jobs.push(body);
      if (outcome === "finished") await runBash(body.command.replaceAll(mountPath, hostPath));
      return job("running", null);
    },
    getJob: async (): Promise<JobView> => job(outcome, outcome === "finished" ? 0 : 1),
  };
}

test("write probe: CPU job on the personal worker, login node reads the same payload, probe stays", async () => {
  const root = await share(STORAGE_ID);
  try {
    const api = fakeWorkerApi("/data/research", root);
    await verifyStorageMappings({ ssh_host: "login" }, [{ storage_id: STORAGE_ID, shared_root: root }], { api, transport: localTransport, poll_ms: 1 });
    expect(api.jobs).toHaveLength(1);
    expect(api.jobs[0]).toMatchObject({ worker_id: "pw-1", gpu_count: 0 });
    const probes = (await readdir(root)).filter((name) => name.startsWith(".wh-probe-"));
    expect(probes).toHaveLength(1);
    expect(await readFile(join(root, probes[0]!), "utf8")).toMatch(/^[0-9a-f]{64}$/);
  } finally { await rm(root, { recursive: true, force: true }); }
});

test("write probe fails when the worker job fails, and never reads the login node", async () => {
  const root = await share(STORAGE_ID);
  try {
    let transportCalls = 0;
    const counting: SlurmTransport = (connection, script, stdin, options) => { transportCalls++; return localTransport(connection, script, stdin, options); };
    const failure = await verifyStorageMappings({ ssh_host: "login" }, [{ storage_id: STORAGE_ID, shared_root: root }], { api: fakeWorkerApi("/data/research", root, "failed"), transport: counting, poll_ms: 1 }).catch((error: unknown) => error);
    expect(failure).toMatchObject({ code: "STORAGE_PROBE_FAILED" });
    expect(transportCalls).toBe(1); // marker read only
  } finally { await rm(root, { recursive: true, force: true }); }
});
