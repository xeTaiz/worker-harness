import { afterEach, beforeEach, expect, test } from "bun:test";
import { chmod, mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { CommandUI } from "../../src/extension/registry.ts";
import { parseDiscovery, type DiscoveryResult } from "../../src/slurm/discovery.ts";
import { migrateLegacyClusterKey } from "../../src/slurm/managed-ssh.ts";
import { buildDiscoveredProfiles, discoveredTargetId, runClusterAdd, type SetupDraft, type SetupOptions } from "../../src/slurm/setup.ts";
import { SlurmClientError, type SlurmTransport } from "../../src/slurm/ssh.ts";
import type { StorageView } from "../../src/types.ts";
import { STORAGE_ID } from "./fixtures.ts";

let home: string;
let env: Record<string, string>;
beforeEach(async () => {
  home = await mkdtemp(join(tmpdir(), "wh-setup-"));
  env = { HOME: home, XDG_CONFIG_HOME: join(home, ".config") };
});
afterEach(async () => { await rm(home, { recursive: true, force: true }); });

/** Scripted UI: answers are consumed in order; a missing answer means the user pressed Escape. */
function scriptedUi(answers: (string | boolean)[]) {
  const prompts: string[] = [];
  const notes: string[] = [];
  const next = (title: string) => { prompts.push(title); return answers.shift(); };
  const ui: CommandUI = {
    input: async (title) => next(title) as string | undefined,
    select: async (title) => next(title) as string | undefined,
    editor: async (title) => next(title) as string | undefined,
    confirm: async (title) => (next(title) ?? false) as boolean,
    notify: (message) => { notes.push(message); },
  };
  return { ui, prompts, notes };
}

const storage: StorageView = { id: STORAGE_ID, name: "research", description: "group share", container_path: "/data/research", marker: ".wh-storage" };
const discovered: DiscoveryResult = parseDiscovery({ commands: [
  { kind: "config", status: "ok", output: "ClusterName = ibex" },
  { kind: "partitions", status: "ok", output: "PartitionName=gpu State=UP MaxTime=1-00:00:00 MaxCPUsPerNode=UNLIMITED MaxMemPerNode=UNLIMITED" },
  { kind: "membership", status: "ok", output: "NodeName=g1 Partition=gpu State=IDLE" },
  { kind: "nodes", status: "ok", output: "NodeName=g1 Partitions=gpu State=IDLE CPUEfctv=64 RealMemory=524288 Gres=gpu:a100:4 CfgTRES=cpu=64,mem=524288M,gres/gpu=4" },
  { kind: "default_account", status: "ok", output: "alice|acct|" },
  { kind: "runtime", status: "ok", output: "apptainer\napptainer version 1.3.0\n/usr/bin/apptainer\nWH_BATCH_RUNTIME_OK\n" },
  { kind: "image", status: "ok", output: JSON.stringify({ data: { attributes: { labels: { "org.worker-harness.runtime": "1" } } } }) },
] }, { mappings: [{ storage_id: STORAGE_ID, shared_root: "/cluster/research" }] }, "2026-11-25T00:00:00Z");

function options(overrides: Partial<SetupOptions> = {}) {
  const calls = { ssh: 0, verify: 0, discover: 0 };
  const transport: SlurmTransport = async () => { calls.ssh++; return ""; };
  const result: SetupOptions = {
    api: { listStorages: async () => [storage], listWorkers: async () => [], createJob: async () => { throw new Error("unused"); }, getJob: async () => { throw new Error("unused"); } },
    env,
    transport,
    resolveSsh: async (destination) => ({ connection: { kind: "alias", alias: destination }, alias: destination }),
    verifyMappings: async () => { calls.verify++; return []; },
    discover: async () => { calls.discover++; return discovered; },
    ...overrides,
  };
  return { options: result, calls };
}

const drafts = async (): Promise<SetupDraft[]> => JSON.parse(await readFile(join(home, ".config", "worker-harness", "setup-drafts.json"), "utf8")).drafts;

test("first run creates the shared key and managed config, then stops with authorization instructions", async () => {
  const { ui } = scriptedUi(["ibex-login", "ibex", "", true]);
  const { options: o, calls } = options();
  const text = await runClusterAdd(ui, "", o);
  expect(text).toContain("ssh-copy-id");
  expect(text).toContain("/cluster-add ibex");
  expect(calls.ssh).toBe(0);
  const directory = join(home, ".config", "worker-harness");
  const secrets = join(home, ".config", "agent-secrets");
  const key = join(secrets, "worker-harness-cluster.ed25519");
  expect((await stat(secrets)).mode & 0o777).toBe(0o700);
  expect((await stat(key)).mode & 0o777).toBe(0o600);
  expect((await stat(key + ".pub")).mode & 0o777).toBe(0o600);
  await expect(stat(join(directory, "id_ed25519"))).rejects.toThrow();
  const config = await readFile(join(directory, "ssh", "ibex", "config"), "utf8");
  expect(config).toStartWith("Host ibex-login\n");
  expect(config).toContain(`IdentityFile "${key}"`);
  expect(config).toContain("IdentitiesOnly yes");
  expect(config).toContain(`UserKnownHostsFile "${join(directory, "known_hosts")}"`);
  expect((await drafts())[0]).toMatchObject({ id: "ibex", phase: "ssh" });
});

test("AGENT_SECRETS_DIR places the cluster key; configs stay in the worker-harness directory", async () => {
  const custom = join(home, "custom-secrets");
  const { options: o } = options({ env: { ...env, AGENT_SECRETS_DIR: custom } });
  await runClusterAdd(scriptedUi(["ibex-login", "ibex", "", true]).ui, "", o);
  const key = join(custom, "worker-harness-cluster.ed25519");
  expect((await stat(key)).mode & 0o777).toBe(0o600);
  expect(await readFile(join(home, ".config", "worker-harness", "ssh", "ibex", "config"), "utf8")).toContain(`IdentityFile "${key}"`);
});

test("declining consent writes nothing", async () => {
  const { ui } = scriptedUi(["ibex-login", "ibex", "", false]);
  const text = await runClusterAdd(ui, "", options().options);
  expect(text).toContain("cancelled before consent");
  await expect(stat(join(home, ".config", "agent-secrets", "worker-harness-cluster.ed25519"))).rejects.toThrow();
});

/** Recreate the pre-agent-secrets layout: key pair in the config dir, managed config pointing at it. */
async function legacySetup(): Promise<{ directory: string; legacy: string; key: string; privateKey: string; publicKey: string }> {
  await runClusterAdd(scriptedUi(["ibex-login", "ibex", "", true]).ui, "", options().options);
  const directory = join(home, ".config", "worker-harness");
  const key = join(home, ".config", "agent-secrets", "worker-harness-cluster.ed25519");
  const legacy = join(directory, "id_ed25519");
  const privateKey = await readFile(key, "utf8");
  const publicKey = await readFile(key + ".pub", "utf8");
  await writeFile(legacy, privateKey, { mode: 0o600 });
  await writeFile(legacy + ".pub", publicKey, { mode: 0o600 });
  await rm(key); await rm(key + ".pub");
  for (const name of ["config", "bootstrap_config"]) {
    const path = join(directory, "ssh", "ibex", name);
    await writeFile(path, (await readFile(path, "utf8")).replace(`IdentityFile "${key}"`, `IdentityFile "${legacy}"`));
  }
  return { directory, legacy, key, privateKey, publicKey };
}

test("a legacy cluster key moves to agent-secrets once and managed configs follow it", async () => {
  const { directory, legacy, key, privateKey, publicKey } = await legacySetup();
  expect(await migrateLegacyClusterKey(env)).toBe(true);
  expect(await readFile(key, "utf8")).toBe(privateKey);
  expect(await readFile(key + ".pub", "utf8")).toBe(publicKey);
  expect((await stat(key)).mode & 0o777).toBe(0o600);
  expect((await stat(join(home, ".config", "agent-secrets"))).mode & 0o777).toBe(0o700);
  await expect(stat(legacy)).rejects.toThrow();
  await expect(stat(legacy + ".pub")).rejects.toThrow();
  const config = await readFile(join(directory, "ssh", "ibex", "config"), "utf8");
  expect(config).toContain(`IdentityFile "${key}"`);
  expect(config).not.toContain(legacy);
  expect((await stat(join(directory, "ssh", "ibex", "config"))).mode & 0o777).toBe(0o600);
  expect(await migrateLegacyClusterKey(env)).toBe(false);
  // The resumed setup accepts the migrated config byte-for-byte (no "configuration changed" refusal).
  const text = await runClusterAdd(scriptedUi([]).ui, "ibex", options().options);
  expect(text).not.toContain("changed");
});

test("a legacy key without its .pub is migrated with the derived public key", async () => {
  const { legacy, key, publicKey } = await legacySetup();
  await rm(legacy + ".pub");
  expect(await migrateLegacyClusterKey(env)).toBe(true);
  expect((await readFile(key + ".pub", "utf8")).split(" ").slice(0, 2)).toEqual(publicKey.split(" ").slice(0, 2));
  expect((await stat(key + ".pub")).mode & 0o777).toBe(0o600);
  await expect(stat(legacy)).rejects.toThrow();
});

test("a world-readable legacy .pub (ssh-keygen default 0644) does not block migration", async () => {
  const { legacy, key, publicKey } = await legacySetup();
  await chmod(legacy + ".pub", 0o644);
  expect(await migrateLegacyClusterKey(env)).toBe(true);
  expect(await readFile(key + ".pub", "utf8")).toBe(publicKey.trim() + "\n");
  expect((await stat(key + ".pub")).mode & 0o777).toBe(0o600);
  await expect(stat(legacy + ".pub")).rejects.toThrow();
});

test("a different key at the new path blocks migration and moves nothing", async () => {
  const { directory, legacy, key } = await legacySetup();
  await mkdir(join(home, ".config", "agent-secrets"), { recursive: true });
  await writeFile(key, "other\n", { mode: 0o600 });
  await writeFile(key + ".pub", "other.pub\n", { mode: 0o600 });
  await expect(migrateLegacyClusterKey(env)).rejects.toThrow("Two different cluster keys");
  expect(await readFile(join(directory, "ssh", "ibex", "config"), "utf8")).toContain(`IdentityFile "${legacy}"`);
  expect((await stat(legacy)).isFile()).toBe(true);
});

test("resume maps a visible storage, verifies, discovers and registers profiles atomically", async () => {
  await runClusterAdd(scriptedUi(["ibex-login", "ibex", "", true]).ui, "", options().options);
  const { ui, prompts } = scriptedUi([`research (${STORAGE_ID}) — group share`, "/cluster/research/", "No", "Register targets", true]);
  const { options: o, calls } = options();
  const text = await runClusterAdd(ui, "ibex", o);
  expect(calls).toEqual({ ssh: 1, verify: 1, discover: 1 });
  expect(prompts[0]).toBe("Storage to map on this cluster");
  expect(text).toContain("registered");
  const saved = JSON.parse(await readFile(join(home, ".config", "worker-harness", "clusters.json"), "utf8"));
  expect(saved.clusters.map((profile: { id: string }) => profile.id)).toEqual(discovered.targets.filter((target) => !target.review_required).map((target) => discoveredTargetId("ibex", target)));
  expect(saved.clusters[0]).toMatchObject({ cluster: "ibex", storages: [{ storage_id: STORAGE_ID, name: "research", shared_root: "/cluster/research" }], account: "acct", ssh_host: "ibex-login" });
  expect(await drafts()).toEqual([]);
});

test("failed storage verification blocks with a resumable draft and registers nothing", async () => {
  await runClusterAdd(scriptedUi(["ibex-login", "ibex", "", true]).ui, "", options().options);
  const failing = options({ verifyMappings: async () => { throw new SlurmClientError("STORAGE_NOT_VERIFIED", "/cluster/research: no readable .wh-storage marker on the login node"); } });
  const text = await runClusterAdd(scriptedUi([`research (${STORAGE_ID}) — group share`, "/cluster/research", "No"]).ui, "ibex", failing.options);
  expect(text).toContain("no readable .wh-storage marker");
  expect(failing.calls.discover).toBe(0);
  expect((await drafts())[0]).toMatchObject({ phase: "blocked" });
  await expect(stat(join(home, ".config", "worker-harness", "clusters.json"))).rejects.toThrow();
});

test("strict SSH failure republishes instructions and keeps the draft", async () => {
  await runClusterAdd(scriptedUi(["ibex-login", "ibex", "", true]).ui, "", options().options);
  const down = options({ transport: async () => { throw new SlurmClientError("SSH_COMMAND_FAILED", "Host key verification failed."); } });
  const text = await runClusterAdd(scriptedUi([]).ui, "ibex", down.options);
  expect(text).toContain("Strict SSH failed");
  expect(text).toContain("StrictHostKeyChecking=ask");
  expect((await drafts())[0]).toMatchObject({ phase: "ssh" });
});

test("discovered profiles reject unresolved blocking issues", () => {
  const draft: SetupDraft = { id: "ibex", revision: 1, phase: "review", description: "", connection: { kind: "alias", alias: "ibex" }, ssh: { ssh_host: "ibex" }, mappings: [{ storage_id: STORAGE_ID, name: "research", shared_root: "/cluster/research" }] };
  expect(buildDiscoveredProfiles(draft, discovered).length).toBeGreaterThan(0);
  expect(() => buildDiscoveredProfiles(draft, { ...discovered, unresolved: [{ kind: "runtime", message: "x", blocking: true }] })).toThrow("unresolved");
});
