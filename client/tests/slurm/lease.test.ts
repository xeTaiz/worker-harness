import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import {
  assertGrantShape, buildBatchScript, buildLeaseCreate, buildStagingFiles, createLeaseToken, hashLeaseToken,
  isDefiniteRefusal, observationFromScheduler, sbatchArguments,
} from "../../src/slurm/lease.ts";
import { parseInventory, sizeResources } from "../../src/slurm/resources.ts";
import { grant, INVENTORY_OUTPUT, profile } from "./fixtures.ts";

const assets = { "start-wh.sh": "#!/bin/bash\necho start\n", "wh-allocation.sh": "#!/bin/bash\necho alloc\n" };
const p = profile();
const resources = sizeResources(p, parseInventory(p, { ...INVENTORY_OUTPUT, observed_at: "2026-11-25T00:00:00Z" }), { gpu_count: 2, walltime_seconds: 7200 });
const request = { profile: p.id, name: "train", command: "python train.py", gpu_count: 2, walltime_seconds: 7200, cwd: "/data/research/proj" };
const runDir = "/cluster/research/.wh-leases/alice/lease-1";

test("lease token is 32 random bytes; only its sha256 hex is sent", () => {
  const token = createLeaseToken();
  expect(token).toMatch(/^[0-9a-f]{64}$/);
  expect(createLeaseToken()).not.toBe(token);
  expect(hashLeaseToken(token)).toBe(createHash("sha256").update(token).digest("hex"));
  const body = buildLeaseCreate("req-1", token, p, request, resources);
  expect(body.token_hash).toBe(hashLeaseToken(token));
  expect(JSON.stringify(body)).not.toContain(token);
});

test("lease creation body follows LeaseCreate with sized resources and the slurm launcher", () => {
  expect(buildLeaseCreate("req-1", "t", p, request, resources)).toEqual({
    request_id: "req-1",
    token_hash: hashLeaseToken("t"),
    spec: {
      name: "train", launcher: "slurm", gpu_count: 2, cpus: resources.cpus, memory_mb: resources.memory_mb, walltime_seconds: 7200,
      slurm: { cluster: "ibex", partition: "gpu", account: "acct", qos: "normal" },
    },
    initial_job: { name: "train", command: "python train.py", gpu_count: 2, cwd: "/data/research/proj" },
  });
  const bare = profile({ account: undefined, qos: undefined });
  expect(buildLeaseCreate("r", "t", bare, { ...request, cwd: undefined }, resources).spec.slurm).toEqual({ cluster: "ibex", partition: "gpu" });
});

test("settings stage the server hostname as worker_name, never the display name", () => {
  const display = grant({ lease: { ...grant().lease, spec: { ...grant().lease.spec, name: "gpu_train run #1" } } });
  const settings = JSON.parse(buildStagingFiles(p, display, "t", resources, runDir, assets)["settings.json"]!);
  expect(settings.worker_name).toBe("wh-ephemeral-0a1b2c3d");
  expect(JSON.stringify(settings)).not.toContain("gpu_train");
});

test("staging writes exactly settings, token, authkey, launcher assets and batch script", () => {
  const files = buildStagingFiles(p, grant(), "the-token", resources, runDir, assets);
  expect(Object.keys(files).sort()).toEqual(["authkey", "batch.sh", "lease.token", "settings.json", "start-wh.sh", "wh-allocation.sh"]);
  expect(files["lease.token"]).toBe("the-token");
  expect(files["authkey"]).toBe("hskey-ephemeral-1");
  expect(files["start-wh.sh"]).toBe(assets["start-wh.sh"]);
  expect(JSON.parse(files["settings.json"]!)).toEqual({
    version: 1, lease_id: "lease-1", worker_id: "worker-1", worker_name: "wh-ephemeral-0a1b2c3d",
    registration_url: "http://100.64.0.1:12888", login_server: "https://wh-hs.example",
    authkey_file: `${runDir}/authkey`, lease_token_file: `${runDir}/lease.token`,
    gpu_count: 2, walltime_seconds: 7200, termination_grace_seconds: 45, runtime: "apptainer",
    storages: [{ name: "research", host_path: "/cluster/research" }, { name: "archive", host_path: "/cluster/archive" }],
  });
  // The Tailnet tag is bound to the pre-auth key (Headscale >= 0.28); never staged.
  expect(files["settings.json"]).not.toContain("tags");
  // Secrets never appear in the settings document or batch script.
  expect(files["settings.json"]).not.toContain("hskey-ephemeral-1");
  expect(files["batch.sh"]).not.toContain("the-token");
});

test("batch script runs the trusted prelude then execs the allocation wrapper with quoted paths", () => {
  const quoted = profile({ sif_path: "/cluster/research/it's.sif" });
  expect(buildBatchScript(quoted, runDir)).toBe([
    "#!/bin/bash", "set -euo pipefail", "umask 077", "module load apptainer/1.3.0",
    `exec /bin/bash '${runDir}/wh-allocation.sh' '${runDir}/start-wh.sh' '/cluster/research/it'\\''s.sif' '${runDir}/settings.json'`, "",
  ].join("\n"));
  expect(buildBatchScript(profile({ runtime_setup: "" }), runDir)).not.toContain("module");
});

test("sbatch arguments: no requeue, clean environment, identity by name+comment, warning signal", () => {
  const args = sbatchArguments(p, resources, "lease-1", runDir);
  expect(args.slice(0, 3)).toEqual(["--parsable", "--no-requeue", "--export=NIL"]);
  expect(args).toContain("--gpus-per-node=a100:2");
  expect(args).toContain("--time=0-02:00:00");
  expect(args).toContain("--account=acct");
  expect(args).toContain("--qos=normal");
  expect(args).toContain("--partition=gpu");
  expect(args).toContain("--job-name=wh-lease-1");
  expect(args).toContain("--comment=wh:lease-1");
  expect(args).toContain("--signal=B:USR1@300");
  expect(args).toContain(`--output=${runDir}/batch.out`);
  expect(args.at(-1)).toBe(`${runDir}/batch.sh`);
  const quiet = sbatchArguments(profile({ warning_seconds: 0, account: undefined, qos: undefined }), resources, "lease-1", runDir);
  expect(quiet.some((arg) => arg.startsWith("--signal") || arg.startsWith("--account") || arg.startsWith("--qos"))).toBe(false);
});

for (const [state, expected, reason] of [
  ["PENDING", "pending", "Resources"],
  ["REQUEUED", "pending", undefined],
  ["CONFIGURING", "starting", undefined],
  ["RUNNING", "starting", undefined],
  ["COMPLETING", "starting", undefined],
  ["COMPLETED", "ended", undefined],
  ["TIMEOUT", "ended", "walltime reached"],
  ["CANCELLED by 1234", "cancelled", "CANCELLED BY 1234"],
  ["FAILED", "failed", "FAILED: NonZeroExitCode"],
  ["NODE_FAIL", "failed", "NODE_FAIL: NonZeroExitCode"],
  ["OUT_OF_MEMORY", "failed", "OUT_OF_MEMORY: NonZeroExitCode"],
  ["PREEMPTED", "failed", "PREEMPTED: NonZeroExitCode"],
] as const) {
  test(`scheduler ${state} → lease ${expected}`, () => {
    const schedulerReason = expected === "pending" && reason ? reason : expected === "failed" ? "NonZeroExitCode" : "None";
    const observation = observationFromScheduler(state, schedulerReason, "4242", 100);
    expect(observation).toEqual({ state: expected, scheduler_job_id: "4242", ...(reason ? { reason } : {}), observed_at: 100 });
  });
}

test("unknown or ambiguous scheduler states never produce a guessed observation", () => {
  expect(observationFromScheduler("", "", "1", 1)).toBeUndefined();
  expect(observationFromScheduler("WEIRD_NEW_STATE", "", "1", 1)).toBeUndefined();
  expect(observationFromScheduler("RUNNING", "", "1", 1)?.state).not.toBe("ready");
});

test("only explicit policy refusals count as definite sbatch failure", () => {
  expect(isDefiniteRefusal(1, "sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified")).toBe(true);
  expect(isDefiniteRefusal(1, "sbatch: error: Job violates accounting/QOS policy")).toBe(true);
  expect(isDefiniteRefusal(1, "sbatch: error: Socket timed out on send/recv operation")).toBe(false);
  expect(isDefiniteRefusal(-9, "Invalid account")).toBe(false);
});

test("grant identities and URLs are validated before they become paths or settings", () => {
  expect(() => assertGrantShape(grant())).not.toThrow();
  expect(() => assertGrantShape(grant({ worker_id: "../etc" }))).toThrow("INVALID_LEASE_GRANT");
  expect(() => assertGrantShape(grant({ lease: { ...grant().lease, id: "a/b" } }))).toThrow("INVALID_LEASE_GRANT");
  expect(() => assertGrantShape(grant({ authkey: "" }))).toThrow("INVALID_LEASE_GRANT");
  // The display name is never a hostname; a non-DNS-label hostname is rejected before staging.
  for (const hostname of ["gpu_train", "Train", "-wh", "a".repeat(64), ""]) expect(() => assertGrantShape(grant({ hostname }))).toThrow("INVALID_LEASE_GRANT");
  expect(() => assertGrantShape(grant({ login_server: "not a url" }))).toThrow("INVALID_LEASE_GRANT");
  expect(() => assertGrantShape(grant({ orchestrator_registration_url: "file:///etc/passwd" }))).toThrow("INVALID_LEASE_GRANT");
});
