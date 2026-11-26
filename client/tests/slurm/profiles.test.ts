import { afterEach, beforeEach, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { ClusterConfigError, loadClusterProfiles, parseClusterProfiles, resolveClusterConfigPath, type Environment } from "../../src/slurm/profiles.ts";

let directory: string;
let configPath: string;

beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), "wh-cluster-profiles-"));
  configPath = join(directory, "clusters.json");
});

afterEach(async () => {
  await rm(directory, { recursive: true, force: true });
});

const STORAGE = "6f0d3a52-6a1e-4c7e-9b0e-2f6a1d3c9e11";

function gpu(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    id: "ibex-gpu",
    cluster: "ibex",
    description: "Preemptible research GPUs; account and utilization limits apply.",
    ssh_host: "ibex-login",
    storages: [{ storage_id: STORAGE, name: "research", shared_root: "/cluster/shared/research group" }],
    sif_path: "/cluster/shared/research group/wh.sif",
    compute_kind: "gpu",
    gpu_type: "a100_80gb",
    runtime: "apptainer",
    account: "research",
    partition: "configured-gpu-partition",
    max_gpus: 8,
    max_walltime_seconds: 3600,
    ...overrides,
  };
}

function cpu(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  const profile = gpu({ id: "ibex-cpu", compute_kind: "cpu", partition: "configured-cpu-partition", max_gpus: 0, ...overrides });
  delete profile.gpu_type;
  return profile;
}

async function save(clusters: unknown = [gpu()], extra: Record<string, unknown> = {}): Promise<void> {
  await writeFile(configPath, JSON.stringify({ version: 1, clusters, ...extra }));
}

async function invalid(field?: string): Promise<ClusterConfigError> {
  const result = await loadClusterProfiles({ WH_CLUSTER_CONFIG: configPath }).then(() => undefined, (error: unknown) => error);
  expect(result).toBeInstanceOf(ClusterConfigError);
  const error = result as ClusterConfigError;
  expect(error.code).toBe("CLUSTER_CONFIG_INVALID");
  expect(error.configPath).toBe(configPath);
  if (field !== undefined) expect(error.field).toBe(field);
  return error;
}

test("config path precedence: explicit override, then XDG, then HOME", () => {
  const env: Environment = { HOME: directory, XDG_CONFIG_HOME: join(directory, "xdg"), WH_CLUSTER_CONFIG: "relative/clusters.json" };
  expect(resolveClusterConfigPath(env)).toBe(resolve("relative/clusters.json"));
  expect(resolveClusterConfigPath({ HOME: directory, XDG_CONFIG_HOME: join(directory, "xdg") })).toBe(join(directory, "xdg", "worker-harness", "clusters.json"));
  expect(resolveClusterConfigPath({ HOME: directory, XDG_CONFIG_HOME: "" })).toBe(join(directory, ".config", "worker-harness", "clusters.json"));
});

test("loader applies defaults and normalizes paths without mutating the document", async () => {
  const document = { version: 1, clusters: [gpu({ storages: [{ storage_id: STORAGE, name: "research", shared_root: "/shared//ibex/" }], ssh_config_file: "/home/u//ssh/config/" })] };
  await writeFile(configPath, JSON.stringify(document));
  const [profile] = await loadClusterProfiles({ WH_CLUSTER_CONFIG: configPath });
  expect(profile).toMatchObject({
    storages: [{ storage_id: STORAGE, name: "research", shared_root: "/shared/ibex" }],
    ssh_config_file: "/home/u/ssh/config",
    runtime_setup: "", warning_seconds: 120, termination_grace_seconds: 30, poll_seconds: 15,
  });
  expect(parseClusterProfiles(document)).toEqual([profile!]);
});

test("missing config means no targets; explicit missing config never falls back", async () => {
  const fallback = join(directory, "worker-harness", "clusters.json");
  await mkdir(dirname(fallback), { recursive: true });
  await writeFile(fallback, JSON.stringify({ version: 1, clusters: [gpu()] }));
  expect(await loadClusterProfiles({ XDG_CONFIG_HOME: directory, WH_CLUSTER_CONFIG: configPath })).toEqual([]);
  expect(await loadClusterProfiles({ XDG_CONFIG_HOME: directory })).toHaveLength(1);
});

test("a storage keeps one cluster root across every profile", async () => {
  await save([gpu(), cpu({ storages: [{ storage_id: STORAGE, name: "research", shared_root: "/other" }] })]);
  expect((await invalid("clusters[1].storages[0].shared_root")).message).toContain(STORAGE);
  await save([gpu(), cpu()]);
  expect(await loadClusterProfiles({ WH_CLUSTER_CONFIG: configPath })).toHaveLength(2);
});

for (const [storages, field] of [
  [[], "storages"],
  [null, "storages"],
  [[null], "storages[0]"],
  [[{ storage_id: "bad/id", name: "a", shared_root: "/a" }], "storages[0].storage_id"],
  [[{ storage_id: "a", name: "bad name", shared_root: "/a" }], "storages[0].name"],
  [[{ storage_id: "a", name: "a", shared_root: "/a", typo: 1 }], "storages[0].typo"],
  [[{ storage_id: "a", name: "a", shared_root: "/a" }, { storage_id: "a", name: "b", shared_root: "/b" }], "storages[1].storage_id"],
  [[{ storage_id: "a", name: "a", shared_root: "/a" }, { storage_id: "b", name: "a", shared_root: "/b" }], "storages[1].name"],
  ...["/", "relative", "/a/../b", "/a:b", "/a,b", "/a;b", "/a\nb"].map((shared_root) => [[{ storage_id: "a", name: "a", shared_root }], "storages[0].shared_root"]),
] as const) {
  test(`storage mapping diagnostics: ${JSON.stringify(storages)}`, async () => {
    await save([gpu({ storages })]);
    await invalid(`clusters[0].${field}`);
  });
}

for (const [document, field] of [
  [null, "config"],
  [{ version: 2, clusters: [] }, "version"],
  [{ version: 1, clusters: [], unexpected: true }, "unexpected"],
  [{ version: 1, clusters: [gpu({ ssh_options: ["-o", "ProxyCommand=x"] })] }, "clusters[0].ssh_options"],
  [{ version: 1, clusters: [gpu({ tailnet_key_file: "/old/key" })] }, "clusters[0].tailnet_key_file"],
  [{ version: 1, clusters: [gpu(), gpu()] }, "clusters[1].id"],
  [{ version: 1, clusters: [{ ...cpu(), gpu_type: "a100" }] }, "clusters[0].gpu_type"],
  [{ version: 1, clusters: [cpu({ max_gpus: 1 })] }, "clusters[0].max_gpus"],
] as const) {
  test(`strict schema rejects ${field}`, () => {
    expect(() => parseClusterProfiles(document)).toThrow(ClusterConfigError);
    try { parseClusterProfiles(document); } catch (error) { expect(error).toMatchObject({ code: "CLUSTER_CONFIG_INVALID", field }); }
  });
}

for (const field of ["id", "cluster", "description", "ssh_host", "storages", "sif_path", "compute_kind", "gpu_type", "runtime", "partition", "max_gpus", "max_walltime_seconds"]) {
  test(`required field is not silently defaulted: ${field}`, async () => {
    const profile = gpu();
    delete profile[field];
    await save([profile]);
    await invalid(`clusters[0].${field}`);
  });
}

for (const ssh_host of ["-oProxyCommand=bad", "user@ibex", "ibex:22", "ibex other", "ibex;touch bad", "$(hostname)", ""]) {
  test(`SSH alias cannot carry options or shell syntax: ${JSON.stringify(ssh_host)}`, async () => {
    await save([gpu({ ssh_host })]);
    await invalid("clusters[0].ssh_host");
  });
}

for (const [field, value] of [
  ["account", "acct\n#SBATCH --exclusive"], ["partition", "gpu --exclusive"], ["qos", ""], ["runtime", "docker"],
  ["runtime_setup", "echo\0x"], ["sif_path", "relative.sif"], ["ssh_config_file", "relative/config"],
  ["warning_seconds", -1], ["termination_grace_seconds", 0.5], ["termination_grace_seconds", 0], ["poll_seconds", 0], ["max_walltime_seconds", "60"],
] as const) {
  test(`invalid value fails: ${field}=${JSON.stringify(value)}`, async () => {
    await save([gpu({ [field]: value })]);
    await invalid(`clusters[0].${field}`);
  });
}

test("malformed JSON keeps its cause without echoing file contents", async () => {
  await writeFile(configPath, '{"credential":"do-not-echo"');
  const error = await invalid();
  expect(error.cause).toBeInstanceOf(SyntaxError);
  expect(error.message).not.toContain("do-not-echo");
});

test("unreadable config is a typed read failure", async () => {
  const error = await loadClusterProfiles({ WH_CLUSTER_CONFIG: directory }).catch((cause: unknown) => cause);
  expect(error).toMatchObject({ code: "CLUSTER_CONFIG_READ_FAILED" });
});
