import { afterEach, beforeEach, expect, test } from "bun:test";
import { spawn } from "node:child_process";
import { chmod, mkdir, mkdtemp, readdir, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { packagedRuntimeAssets, SlurmClient, type SlurmApi } from "../../src/slurm/client.ts";
import { hashLeaseToken } from "../../src/slurm/lease.ts";
import type { SlurmTransport } from "../../src/slurm/ssh.ts";
import type { LeaseCreate, LeaseObservation, LeaseState } from "../../src/types.ts";
import { ARCHIVE_ID, grant, INVENTORY_OUTPUT, leaseView, profileDocument, STORAGE_ID } from "./fixtures.ts";

/**
 * Hermetic cluster: the "login node" is local bash with fake Slurm binaries on PATH
 * and two tmp directories as shares. Every remote helper script really runs.
 */
let root: string, bin: string, research: string, archive: string, env: Record<string, string>;

async function command(name: string, body: string): Promise<void> {
  await writeFile(join(bin, name), `#!/bin/bash\nset -eu\n${body}\n`);
  await chmod(join(bin, name), 0o755);
}

const transport: SlurmTransport = (_connection, script, stdin = "") => {
  const { promise, resolve, reject } = Promise.withResolvers<string>();
  const child = spawn("/bin/bash", ["-c", `module() { return 0; }\n${script}`], { env: { PATH: `${bin}:/usr/bin:/bin`, FAKE: root, HOME: root } });
  let stdout = "", stderr = "";
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  child.on("close", (code) => code === 0 ? resolve(stdout) : reject(new Error(stderr || `exit ${code}`)));
  child.stdin.end(stdin);
  return promise;
};

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "wh-slurm-client-"));
  bin = join(root, "bin"); research = join(root, "research"); archive = join(root, "archive");
  await Promise.all([mkdir(bin), mkdir(research), mkdir(archive)]);
  await writeFile(join(research, ".wh-storage"), STORAGE_ID + "\n");
  await writeFile(join(archive, ".wh-storage"), ARCHIVE_ID + "\n");
  await command("sinfo", `printf '%s\\n' ${JSON.stringify(INVENTORY_OUTPUT.sinfo)}`);
  await command("scontrol", `case "$*" in *nodes*) printf '%s\\n' ${JSON.stringify(INVENTORY_OUTPUT.nodes)} ;; *) printf '%s\\n' ${JSON.stringify(INVENTORY_OUTPUT.partition)} ;; esac`);
  await command("sbatch", `printf '%s\\n' "$*" >> "$FAKE/sbatch.log"; cat "$FAKE/sbatch.stdout" 2>/dev/null || echo '4242;ibex'; exit "$(cat "$FAKE/sbatch.exit" 2>/dev/null || echo 0)"`);
  await command("squeue", `cat "$FAKE/squeue.txt" 2>/dev/null || true`);
  await command("sacct", `cat "$FAKE/sacct.txt" 2>/dev/null || true`);
  const config = join(root, "clusters.json");
  await writeFile(config, JSON.stringify({ version: 1, clusters: [profileDocument({
    storages: [{ storage_id: STORAGE_ID, name: "research", shared_root: research }, { storage_id: ARCHIVE_ID, name: "archive", shared_root: archive }],
  })] }));
  env = { WH_CLUSTER_CONFIG: config, XDG_STATE_HOME: join(root, "state"), HOME: root };
});

afterEach(async () => { await rm(root, { recursive: true, force: true }); });

function fakeApi(stateAfterPatch?: LeaseState) {
  const leases: LeaseCreate[] = [];
  const patches: LeaseObservation[] = [];
  const api: SlurmApi = {
    baseUrl: "https://wh.test",
    // Like the server: one lease per request_id, the same lease on replay.
    createLease: async (body) => {
      leases.push(body);
      const id = body.request_id === "req-1" ? "lease-1" : `lease-${body.request_id}`;
      return grant({ lease: leaseView({ id, spec: body.spec }) });
    },
    patchLease: async (_id, observation) => { patches.push(observation); return leaseView({ state: stateAfterPatch ?? observation.state }); },
    listWorkers: async () => [],
    createJob: async () => { throw new Error("unused"); },
    getJob: async () => { throw new Error("unused"); },
  };
  return { api, leases, patches };
}

const assets = async () => ({ "start-wh.sh": "#!/bin/bash\n# start\n", "wh-allocation.sh": "#!/bin/bash\n# alloc\n" });
const request = { profile: "ibex-gpu-a100", name: "train", command: "python train.py", gpu_count: 1, walltime_seconds: 3600 };
const sbatchCalls = async () => (await readFile(join(root, "sbatch.log"), "utf8").catch(() => "")).split("\n").filter(Boolean);

test("submit reserves, stages a private run directory, sbatches once and reports submitted", async () => {
  const { api, leases, patches } = fakeApi();
  const client = new SlurmClient({ api, transport, env, assets, now: () => 1000 });
  const result = await client.submit(request, "req-1");

  expect(leases).toHaveLength(1);
  expect(leases[0]).toMatchObject({ request_id: "req-1", spec: { launcher: "slurm", gpu_count: 1, walltime_seconds: 3600, slurm: { cluster: "ibex", partition: "gpu" } }, initial_job: { command: "python train.py", gpu_count: 1 } });
  const parent = join(research, ".wh-leases", userInfo().username);
  const runDir = join(parent, "lease-1");
  expect(result).toEqual({ request_id: "req-1", lease_id: "lease-1", worker_id: "worker-1", initial_job_id: "job-1", scheduler_job_id: "4242", state: "submitted", run_dir: runDir });

  const token = await readFile(join(runDir, "lease.token"), "utf8");
  expect(hashLeaseToken(token)).toBe(leases[0]!.token_hash);
  expect(await readFile(join(runDir, "authkey"), "utf8")).toBe("hskey-ephemeral-1");
  expect((await readdir(runDir)).sort()).toEqual(["authkey", "batch.sh", "lease.token", "runtime", "settings.json", "start-wh.sh", "submission-started", "submit.lock", "submitted.json", "wh-allocation.sh"]);
  for (const name of ["authkey", "lease.token", "settings.json"]) expect((await stat(join(runDir, name))).mode & 0o777).toBe(0o600);
  expect((await stat(runDir)).mode & 0o777).toBe(0o700);
  // Private per-user parent; the shared parent is sticky and open so other cluster accounts can add theirs.
  expect((await stat(parent)).mode & 0o777).toBe(0o700);
  expect((await stat(join(research, ".wh-leases"))).mode & 0o7777).toBe(0o1777);
  const settings = JSON.parse(await readFile(join(runDir, "settings.json"), "utf8"));
  expect(settings.worker_name).toBe("wh-ephemeral-0a1b2c3d");
  expect(settings.storages).toEqual([{ name: "research", host_path: research }, { name: "archive", host_path: archive }]);

  const calls = await sbatchCalls();
  expect(calls).toHaveLength(1);
  expect(calls[0]).toContain("--job-name=wh-lease-1");
  expect(calls[0]).toEndWith(`${runDir}/batch.sh`);
  expect(patches).toEqual([{ state: "submitted", scheduler_job_id: "4242", observed_at: 1000 }]);
});

test("an existing shared .wh-leases parent is used as-is: never chmodded, staging goes into the caller's own child", async () => {
  // Another cluster account (or the admin) created the shared parent; we must not need to chmod it.
  const shared = join(research, ".wh-leases");
  await mkdir(shared);
  await chmod(shared, 0o755);
  await mkdir(join(shared, "someone-else"), { mode: 0o700 });
  const { api } = fakeApi();
  const result = await new SlurmClient({ api, transport, env, assets, now: () => 1000 }).submit(request, "req-1");
  expect(result.run_dir).toBe(join(shared, userInfo().username, "lease-1"));
  expect((await stat(shared)).mode & 0o7777).toBe(0o755);
  expect((await readdir(shared)).sort()).toEqual(["someone-else", userInfo().username].sort());
});

test("replaying a completed request_id never reserves or submits again", async () => {
  const { api, leases } = fakeApi();
  const client = new SlurmClient({ api, transport, env, assets });
  const first = await client.submit(request, "req-1");
  const second = await client.submit(request, "req-1");
  expect(second).toEqual(first);
  expect(leases).toHaveLength(1);
  expect(await sbatchCalls()).toHaveLength(1);
});

test("a crash after reservation replays POST /leases with the same request_id and token hash", async () => {
  const { api, leases } = fakeApi();
  let failStage = true;
  const flaky: SlurmTransport = (connection, script, stdin, options) => {
    if (script.includes("# wh:stage") && failStage) { failStage = false; return Promise.reject(new Error("connection reset")); }
    return transport(connection, script, stdin, options);
  };
  const client = new SlurmClient({ api, transport: flaky, env, assets });
  await expect(client.submit(request, "req-1")).rejects.toThrow("connection reset");
  expect(await sbatchCalls()).toHaveLength(0);
  await client.submit(request, "req-1");
  expect(leases).toHaveLength(2);
  expect(leases[1]).toEqual(leases[0]!);
  expect(await sbatchCalls()).toHaveLength(1);
});

test("a request_id reused for a different request is a conflict", async () => {
  const { api } = fakeApi();
  const client = new SlurmClient({ api, transport, env, assets });
  await client.submit(request, "req-1");
  await expect(client.submit({ ...request, command: "rm -rf /" }, "req-1")).rejects.toThrow("SUBMISSION_KEY_CONFLICT");
});

test("a wrong storage marker on the login node blocks before any reservation", async () => {
  await writeFile(join(archive, ".wh-storage"), STORAGE_ID + "\n");
  const { api, leases } = fakeApi();
  const client = new SlurmClient({ api, transport, env, assets });
  await expect(client.submit(request, "req-1")).rejects.toThrow("STORAGE_MARKER_MISMATCH");
  expect(leases).toHaveLength(0);
});

test("a definite sbatch refusal reports failed; an ambiguous error is recovered from the scheduler", async () => {
  await command("sbatch", `printf '%s\\n' "$*" >> "$FAKE/sbatch.log"; echo 'sbatch: error: Invalid account or account/partition combination specified' >&2; exit 1`);
  const refused = fakeApi();
  await expect(new SlurmClient({ api: refused.api, transport, env, assets }).submit(request, "req-1")).rejects.toThrow("SBATCH_REFUSED");
  expect(refused.patches.map((patch) => patch.state)).toEqual(["failed"]);

  await command("sbatch", `printf '%s\\n' "$*" >> "$FAKE/sbatch.log"; echo 'Socket timed out' >&2; exit 1`);
  await writeFile(join(root, "squeue.txt"), "5151|wh-lease-req-2|wh:lease-req-2|PENDING|Priority\n");
  const ambiguous = fakeApi();
  const result = await new SlurmClient({ api: ambiguous.api, transport, env, assets }).submit(request, "req-2");
  expect(result.scheduler_job_id).toBe("5151");
  expect(ambiguous.patches[0]).toMatchObject({ state: "submitted", scheduler_job_id: "5151" });
});

test("an ambiguous sbatch with no visible allocation is uncertain and is never resubmitted", async () => {
  await command("sbatch", `printf '%s\\n' "$*" >> "$FAKE/sbatch.log"; exit 1`);
  const { api } = fakeApi();
  const client = new SlurmClient({ api, transport, env, assets });
  await expect(client.submit(request, "req-1")).rejects.toThrow("SUBMISSION_UNCERTAIN");
  await expect(client.submit(request, "req-1")).rejects.toThrow("SUBMISSION_UNCERTAIN");
  expect(await sbatchCalls()).toHaveLength(1);
});

test("polling reports forward-only observations and stops at a terminal state", async () => {
  const { api, patches } = fakeApi();
  let now = 1000;
  const client = new SlurmClient({ api, transport, env, assets, now: () => now });
  await client.submit(request, "req-1");

  await writeFile(join(root, "squeue.txt"), "4242|wh-lease-1|wh:lease-1|PENDING|Resources\n");
  now = 1001; await client.pollOnce();
  await writeFile(join(root, "squeue.txt"), "4242|wh-lease-1|wh:lease-1|RUNNING|None\n9999|someone-else|x|RUNNING|None\n");
  now = 1002; await client.pollOnce();
  now = 1003; await client.pollOnce(); // unchanged: no duplicate PATCH
  await writeFile(join(root, "squeue.txt"), "");
  await writeFile(join(root, "sacct.txt"), "4242|wh-lease-1|wh:lease-1|TIMEOUT|None\n");
  now = 1004; await client.pollOnce();
  now = 1005; await client.pollOnce(); // terminal: no longer polled

  expect(patches.map((patch) => [patch.state, patch.observed_at])).toEqual([["submitted", 1000], ["pending", 1001], ["starting", 1002], ["ended", 1004]]);
  expect(patches[1]).toEqual({ state: "pending", scheduler_job_id: "4242", reason: "Resources", observed_at: 1001 });
  expect(await client.journals().active()).toEqual([]);
});

test("the packaged launcher files are the ones in worker/", async () => {
  // If this fails: `bun run scripts/package-runtime-assets.ts` in client/.
  const source = (path: string) => readFile(new URL(`../../../worker/${path}`, import.meta.url), "utf8");
  const packaged = await packagedRuntimeAssets();
  expect(packaged["start-wh.sh"] === (await source("start-wh.sh"))).toBe(true);
  expect(packaged["wh-allocation.sh"] === (await source("slurm/wh-allocation.sh"))).toBe(true);
});

test("journals are namespaced by orchestrator URL", async () => {
  const first = fakeApi();
  await new SlurmClient({ api: first.api, transport, env, assets }).submit(request, "req-1");
  const other = fakeApi();
  const elsewhere = new SlurmClient({ api: { ...other.api, baseUrl: "https://other.test" }, transport, env, assets });
  await writeFile(join(root, "squeue.txt"), "4242|wh-lease-1|wh:lease-1|RUNNING|None\n");
  await elsewhere.pollOnce();
  expect(other.patches).toEqual([]);
});
