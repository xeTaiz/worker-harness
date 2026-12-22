/**
 * `/cluster-add`: SSH-first, resumable cluster setup. Explicit consent is the
 * boundary for retained local state; every phase is saved as a private draft.
 */
import { createHash } from "node:crypto";
import { rename, rm } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { dirname, join, posix } from "node:path";
import type { CommandUI } from "../extension/registry.ts";
import type { StorageView, WorkerView, JobCreate, JobView } from "../types.ts";
import { discoverCluster, normalizeRuntimeSetup, type DiscoveryResult, type DiscoveryTarget } from "./discovery.ts";
import {
  CONTROL_CHARACTERS, exists, managedConfigPath, migrateLegacyClusterKey, prepareManagedConnection, privateFile, privateRead, replacePrivateJson, resolveSetupSsh,
  safeRead, sharedKeyPaths, sshInstructions, sshLayout, validateKey, withConfigLock, type Connection,
} from "./managed-ssh.ts";
import { DEFAULT_ALLOCATION_WALLTIME_SECONDS, IDENTIFIER, loadClusterProfiles, parseClusterProfiles, type ClusterProfile, type Environment, type StorageMapping } from "./profiles.ts";
import { SlurmClientError, sshTransport, type SlurmTransport, type SshConnection } from "./ssh.ts";
import { verifyStorageMappings } from "./storage.ts";

export type SetupPhase = "connection" | "ssh" | "mappings" | "discovery" | "blocked" | "review";
export interface SetupDraft {
  id: string;
  revision: number;
  phase: SetupPhase;
  description: string;
  connection: Connection;
  ssh: SshConnection;
  mappings: StorageMapping[];
  mappings_complete?: boolean;
  runtime_setup?: string;
  sif_path?: string;
  account?: string;
  discovery?: DiscoveryResult;
  selected_targets?: string[];
  advanced?: Partial<Pick<ClusterProfile, "max_walltime_seconds" | "termination_grace_seconds" | "warning_seconds" | "poll_seconds" | "max_cpus" | "max_memory_mb" | "qos" | "constraint">>;
  blockers?: string[];
}

export interface SetupApi {
  listStorages(): Promise<StorageView[]>;
  listWorkers(): Promise<WorkerView[]>;
  createJob(body: JobCreate): Promise<JobView>;
  getJob(id: string): Promise<JobView>;
}

export interface SetupOptions {
  api: SetupApi;
  env?: Environment;
  transport?: SlurmTransport;
  discover?: typeof discoverCluster;
  verifyMappings?: typeof verifyStorageMappings;
  resolveSsh?: typeof resolveSetupSsh;
  signal?: AbortSignal;
}

class Cancelled extends Error {}

const ADVANCED_FIELDS: Readonly<Record<string, true>> = {
  max_walltime_seconds: true, termination_grace_seconds: true, warning_seconds: true, poll_seconds: true,
  max_cpus: true, max_memory_mb: true, qos: true, constraint: true,
};

function draftsPath(env: Environment): string {
  return join(sshLayout(env).directory, "setup-drafts.json");
}

async function readDrafts(env: Environment): Promise<SetupDraft[]> {
  const path = draftsPath(env);
  const raw = await safeRead(path);
  if (raw === undefined) return [];
  await privateRead(path);
  const document = JSON.parse(raw);
  if (document.version !== 1 || !Array.isArray(document.drafts) || document.drafts.some((draft: SetupDraft) => !IDENTIFIER.test(draft.id) || !Number.isSafeInteger(draft.revision) || !draft.ssh || !draft.connection || !Array.isArray(draft.mappings))) {
    throw new Error(`Invalid private setup drafts: ${path}`);
  }
  return document.drafts;
}

/** Optimistic revision check: two concurrent `/cluster-add` invocations never silently overwrite each other. */
async function saveDraft(draft: SetupDraft, env: Environment): Promise<void> {
  await withConfigLock(env, async () => {
    const drafts = await readDrafts(env);
    const index = drafts.findIndex((entry) => entry.id === draft.id);
    if ((index < 0 ? 0 : drafts[index]!.revision) !== draft.revision) throw new Error("This setup draft changed in another invocation; resume the newest saved version");
    const next = { ...draft, revision: draft.revision + 1 };
    if (index < 0) drafts.push(next); else drafts[index] = next;
    await replacePrivateJson(draftsPath(env), { version: 1, drafts });
    draft.revision = next.revision;
  });
}

/** Deterministic target identity includes the exact scheduler tokens, not a lossy slug. */
export function discoveredTargetId(cluster: string, target: DiscoveryTarget): string {
  const identity = `${target.partition}\0${target.compute_kind}\0${target.gpu_type ?? ""}`;
  const suffix = createHash("sha256").update(identity).digest("hex").slice(0, 12);
  const label = `${target.partition}-${target.compute_kind}${target.gpu_type ? `-${target.gpu_type}` : ""}`.replace(/[^A-Za-z0-9_-]/g, "-");
  return `${cluster}-${label}-${suffix}`;
}

export function buildDiscoveredProfiles(draft: SetupDraft, result: DiscoveryResult): ClusterProfile[] {
  if (!result.runtime || !result.sif_path || !draft.mappings.length || result.unresolved.some((issue) => issue.blocking)) throw new Error("Setup prerequisites remain unresolved; no profiles can be registered");
  const profiles = result.targets.filter((target) => !draft.selected_targets || draft.selected_targets.includes(discoveredTargetId(draft.id, target))).map((target) => ({
    id: discoveredTargetId(draft.id, target),
    cluster: result.cluster_name ?? draft.id,
    description: draft.description || draft.id,
    ...draft.ssh,
    storages: draft.mappings,
    runtime: result.runtime!.executable,
    runtime_setup: result.runtime!.prelude,
    sif_path: result.sif_path,
    ...(result.account ? { account: result.account } : {}),
    termination_grace_seconds: 30,
    warning_seconds: 120,
    poll_seconds: 15,
    ...draft.advanced,
    partition: target.partition,
    compute_kind: target.compute_kind,
    ...(target.compute_kind === "gpu" ? { gpu_type: target.gpu_type, max_gpus: target.max_gpus } : { max_gpus: 0 }),
    max_walltime_seconds: Math.min(draft.advanced?.max_walltime_seconds ?? DEFAULT_ALLOCATION_WALLTIME_SECONDS, target.max_walltime_seconds),
  }));
  if (!profiles.length) throw new Error("Select at least one discovered target");
  return parseClusterProfiles({ version: 1, clusters: profiles });
}

/** The only completed-profile write: validate and commit the entire set or none. */
export async function commitSetupProfiles(draft: SetupDraft, profiles: ClusterProfile[], env: Environment): Promise<{ draftRetained: boolean }> {
  return withConfigLock(env, async () => {
    const { configPath, directory } = sshLayout(env);
    const before = await safeRead(configPath);
    const document = before === undefined ? { version: 1, clusters: [] } : JSON.parse(before);
    parseClusterProfiles(document, configPath);
    const next = { version: 1, clusters: [...document.clusters, ...profiles] };
    parseClusterProfiles(next, configPath);
    const drafts = await readDrafts(env);
    if (drafts.find((entry) => entry.id === draft.id)?.revision !== draft.revision) throw new Error("Setup draft changed concurrently; resume before registering");
    const temporary = join(directory, `.clusters-${randomUUID()}.tmp`);
    try {
      await privateFile(temporary, JSON.stringify(next, null, 2) + "\n");
      if (await safeRead(configPath) !== before) throw new Error("Cluster configuration changed concurrently; no targets registered");
      await rename(temporary, configPath);
    } finally { await rm(temporary, { force: true }); }
    // A completed draft left by an interrupted cleanup is harmless: a repeated commit rejects the existing IDs.
    try {
      await replacePrivateJson(draftsPath(env), { version: 1, drafts: drafts.filter((entry) => entry.id !== draft.id) });
      return { draftRetained: false };
    } catch { return { draftRetained: true }; }
  });
}

function validRoot(value: string): boolean {
  return value.startsWith("/") && posix.normalize(value) !== "/" && !value.split("/").some((part) => part === "." || part === "..") && !/[:,;]/.test(value);
}

/** Returns the text to post into the conversation (instructions, blockers or the registration summary). */
export async function runClusterAdd(ui: CommandUI, args: string, options: SetupOptions): Promise<string> {
  const env = options.env ?? process.env;
  const transport = options.transport ?? sshTransport;
  const verify = options.verifyMappings ?? verifyStorageMappings;
  const discover = options.discover ?? discoverCluster;
  const signal = options.signal;
  const published: string[] = [];
  let draft: SetupDraft | undefined;
  let consented = false;
  const choose = async (title: string, choices: string[]): Promise<string> => {
    signal?.throwIfAborted();
    const value = await ui.select(title, choices);
    if (value === undefined) throw new Cancelled();
    return value;
  };
  const input = async (title: string, current = "", validate?: (value: string) => boolean, allowEmpty = false): Promise<string> => {
    for (;;) {
      signal?.throwIfAborted();
      const value = await ui.input(title, current || undefined);
      if (value === undefined) throw new Cancelled();
      const answer = value === "" ? current : value.trim();
      if ((!answer && !allowEmpty) || CONTROL_CHARACTERS.test(answer) || (validate && !validate(answer))) { ui.notify("Invalid value; correct this field or Escape to pause.", "error"); continue; }
      return answer;
    }
  };
  const block = async (blockers: string[], advice: string): Promise<string> => {
    draft!.phase = "blocked";
    draft!.blockers = blockers;
    await saveDraft(draft!, env);
    published.push(`Setup ${draft!.id} blocked and saved for resume:\n${blockers.join("\n")}\n${advice} Resume: /cluster-add ${draft!.id}`);
    return published.join("\n\n");
  };
  try {
    const { configPath } = sshLayout(env);
    const { key } = sharedKeyPaths(env);
    // Reject a symlink/non-regular config before any prompt or credential creation.
    await safeRead(configPath);
    // Relocates an already-consented legacy key; the consent text below then names the real path.
    await migrateLegacyClusterKey(env);
    const existing = await loadClusterProfiles(env);
    const drafts = await readDrafts(env);
    const requested = args.trim();
    draft = requested ? drafts.find((entry) => entry.id === requested) : undefined;
    if (!requested && drafts.length) {
      const choice = await choose("Resume cluster setup?", [...drafts.map((entry) => `Resume ${entry.id} (${entry.phase})`), "New cluster"]);
      draft = drafts.find((entry) => choice === `Resume ${entry.id} (${entry.phase})`);
    }
    if (!draft) {
      const destination = await input("SSH destination (alias or user@host)");
      const resolved = await (options.resolveSsh ?? resolveSetupSsh)(destination, env);
      const suggestion = requested || destination.split("@").at(-1)!.split(".")[0]!.replace(/[^A-Za-z0-9_-]/g, "-");
      const id = await input("Cluster name", suggestion, (value) => IDENTIFIER.test(value) && !drafts.some((entry) => entry.id === value) && !existing.some((entry) => entry.id === value || entry.id.startsWith(`${value}-`)));
      const description = await input("Description (optional)", "", undefined, true);
      draft = { id, revision: 0, phase: "connection", description, connection: resolved.connection, ssh: { ssh_host: resolved.alias, ssh_config_file: managedConfigPath(env, id) }, mappings: [] };
      if (await exists(key)) await validateKey(key);
      else if (await exists(key + ".pub")) throw new Error("Shared public key exists without its private key; nothing was overwritten");
      if (await exists(dirname(draft.ssh.ssh_config_file!))) throw new Error("SSH destination already exists; no credential or draft was written");
      const consent = `${await exists(key) ? `Reuse the shared SSH key at ${key}; never replace it.` : `Generate one shared, initially UNENCRYPTED Ed25519 key at ${key}.`} Save private resumable state and a managed SSH config with user-only permissions? No keys or host trust are installed remotely. Storage verification later runs one CPU write-probe job on your personal worker and reads it on the login node; probe files are left in place. No allocation.`;
      if (!await ui.confirm("Create shared SSH connection and save resumable setup?", consent)) throw new Cancelled();
      consented = true;
      await saveDraft(draft, env);
    } else consented = true;

    const credential = await prepareManagedConnection(draft.id, draft.connection, draft.ssh.ssh_host, env);
    if (credential.warning) ui.notify(credential.warning, "warning");
    if (draft.phase === "connection") {
      draft.phase = "ssh";
      await saveDraft(draft, env);
      published.push(`Authorize the shared key and confirm the host key, then run /cluster-add ${draft.id}:`, ...await sshInstructions([{ id: draft.id, ...draft.ssh }], credential, env));
      return published.join("\n\n");
    }
    try {
      await transport(draft.ssh, "true", undefined, { timeout_ms: 15_000, signal });
    } catch (error) {
      if (signal?.aborted) throw error;
      const message = error instanceof Error ? error.message : "connection unavailable";
      const hostKeyFailure = /host.?key|known_hosts|host identification/i.test(message);
      published.push(`Strict SSH failed: ${message}`, ...await sshInstructions([{ id: draft.id, ...draft.ssh }], credential, env, hostKeyFailure), `Key and draft retained. Resume: /cluster-add ${draft.id}`);
      return published.join("\n\n");
    }

    const collectMapping = async (): Promise<void> => {
      let storages: StorageView[] = [];
      try { storages = await options.api.listStorages(); }
      catch (error) { ui.notify(`Storage catalogue unavailable: ${error instanceof Error ? error.message : String(error)}`, "warning"); }
      const choices = storages.filter((storage) => !draft!.mappings.some((mapping) => mapping.storage_id === storage.id));
      if (!choices.length) throw new Error("No further storages are visible to you; an admin must assign storages to your groups first");
      const label = (storage: StorageView) => `${storage.name} (${storage.id})${storage.description ? ` — ${storage.description}` : ""}`;
      const selected = await choose("Storage to map on this cluster", choices.map(label));
      const storage = choices.find((entry) => label(entry) === selected)!;
      const root = await input(`Root of storage ${storage.name} on the cluster (absolute path containing .wh-storage)`, "", validRoot);
      draft!.mappings.push({ storage_id: storage.id, name: storage.name, shared_root: posix.normalize(root).replace(/\/$/, "") });
      await saveDraft(draft!, env);
    };
    if (draft.blockers?.some((message) => message.startsWith("Storage verification failed:"))) {
      const action = await choose("Saved storage verification is unresolved", ["Retry saved mappings", "Edit storage mappings", "Save and exit"]);
      if (action === "Save and exit") throw new Cancelled();
      if (action === "Edit storage mappings") {
        draft.mappings = [];
        draft.mappings_complete = false;
        await saveDraft(draft, env);
      }
    }
    if (!draft.mappings.length) await collectMapping();
    if (!draft.mappings_complete) {
      while (await choose("Map another storage?", ["No", "Yes"]) === "Yes") await collectMapping();
      draft.mappings_complete = true;
      await saveDraft(draft, env);
    }

    draft.phase = "mappings";
    await saveDraft(draft, env);
    ui.notify("Verifying storage markers and writing one probe per storage from your personal worker. No Slurm allocation.", "info");
    try {
      await verify(draft.ssh, draft.mappings, { api: options.api, transport, signal });
    } catch (error) {
      if (signal?.aborted) throw error;
      return await block([`Storage verification failed: ${error instanceof Error ? error.message : String(error)}`], "No mapping was assumed verified; no target registered. Fix the cluster root or your personal worker's storage, then retry.");
    }

    draft.phase = "discovery";
    await saveDraft(draft, env);
    let result: DiscoveryResult;
    for (;;) {
      ui.notify("Discovering Slurm CPU/GPU targets and a compatible runtime/image (read-only; no allocation).", "info");
      result = await discover(draft.ssh, { mappings: draft.mappings, ...(draft.sif_path ? { sif_path: draft.sif_path } : {}), ...(draft.runtime_setup !== undefined ? { runtime_setup: draft.runtime_setup } : {}), ...(draft.account ? { account: draft.account } : {}) }, { transport, signal });
      draft.discovery = result;
      await saveDraft(draft, env);
      const unresolved = result.unresolved.filter((issue) => issue.blocking);
      if (!unresolved.length) break;
      const fixable = unresolved.some((issue) => issue.kind === "runtime" || issue.kind === "image");
      draft.phase = "blocked";
      draft.blockers = unresolved.map((issue) => issue.message);
      await saveDraft(draft, env);
      const action = await choose(`Discovery prerequisites unresolved:\n${draft.blockers.join("\n")}`, [...(fixable ? ["Provide missing runtime / image"] : []), "Retry discovery", "Save and exit"]);
      if (action === "Save and exit") return await block(draft.blockers, "No target registered. Provision the missing prerequisites.");
      if (action === "Provide missing runtime / image") {
        if (unresolved.some((issue) => issue.kind === "runtime")) {
          for (;;) {
            const prelude = await ui.editor("Trusted runtime shell prelude (literal `module load …` or a quoted PATH export only; never secrets)", draft.runtime_setup ?? "");
            if (prelude === undefined) throw new Cancelled();
            try { draft.runtime_setup = normalizeRuntimeSetup(prelude); break; }
            catch (error) { ui.notify(error instanceof Error ? error.message : "Unsupported runtime prelude", "error"); }
          }
        }
        if (unresolved.some((issue) => issue.kind === "image")) draft.sif_path = posix.normalize(await input("Worker SIF on the cluster (absolute path; image label org.worker-harness.runtime=1)", draft.sif_path, validRoot));
        await saveDraft(draft, env);
      }
    }
    if (result.unresolved.some((issue) => issue.kind === "billing") && !draft.account) {
      const selection = await choose("Billing default unresolved (scheduler may choose its default)", ["Use scheduler default", ...result.accounts.map((account) => `Account ${account}`)]);
      if (selection !== "Use scheduler default") {
        draft.account = selection.slice("Account ".length);
        result = await discover(draft.ssh, { mappings: draft.mappings, sif_path: result.sif_path, runtime_setup: result.runtime?.prelude, account: draft.account }, { transport, signal });
        draft.discovery = result;
        await saveDraft(draft, env);
      }
    }
    const available: Record<string, true> = {};
    for (const target of result.targets) available[discoveredTargetId(draft.id, target)] = true;
    const hadSelection = draft.selected_targets !== undefined;
    if (draft.selected_targets) draft.selected_targets = draft.selected_targets.filter((id) => available[id]);
    draft.selected_targets ??= result.targets.filter((target) => !target.review_required).map((target) => discoveredTargetId(draft!.id, target));
    if (!draft.selected_targets.length) {
      const candidates = result.targets.map((target) => `${target.partition} ${target.compute_kind}${target.gpu_type ? ` ${target.gpu_type}` : ""}`);
      if (!candidates.length) throw new Error("No supported discovered targets; correct scheduler/inventory prerequisites and resume");
      const selected = await choose(hadSelection ? "Saved targets are no longer available — select a discovered target" : "All visible targets require explicit site-policy review (no permission guarantee)", [...candidates, "Save and exit"]);
      if (selected === "Save and exit") throw new Cancelled();
      draft.selected_targets = [discoveredTargetId(draft.id, result.targets[candidates.indexOf(selected)]!)];
    }
    draft.phase = "review";
    draft.blockers = [];
    await saveDraft(draft, env);

    let profiles: ClusterProfile[];
    for (;;) {
      profiles = buildDiscoveredProfiles(draft, result);
      const review = [
        `Review cluster ${draft.id}${draft.description ? ` — ${draft.description}` : ""}`,
        `SSH: ${draft.ssh.ssh_host} (strict test passed); scheduler cluster: ${profiles[0]!.cluster}`,
        ...draft.mappings.map((mapping, index) => `${index ? "Storage" : "Run storage"}: ${mapping.name} (${mapping.storage_id}) at ${mapping.shared_root}`),
        `Runtime: ${result.runtime?.executable}; image: ${result.sif_path}`,
        `Billing: ${result.account ?? "scheduler default"}`,
        ...profiles.map((profile) => `${profile.id}: ${profile.partition} ${profile.compute_kind}${profile.compute_kind === "gpu" ? ` ${profile.gpu_type} × up to ${profile.max_gpus}` : ""}; allocation ceiling ${profile.max_walltime_seconds}s`),
        ...result.targets.filter((target) => target.review_required).map((target) => `Site-policy review required: ${discoveredTargetId(draft!.id, target)} (${target.partition}); excluded unless selected in Edit review.`),
        "Permissions are verified only at submission; discovery is not permission proof.",
      ].join("\n");
      const action = await choose(review, ["Register targets", "Edit review", "Advanced", "Save and exit"]);
      if (action === "Save and exit") throw new Cancelled();
      if (action === "Register targets") break;
      try {
        if (action === "Advanced") {
          const edited = await ui.editor("Advanced allocation settings (JSON)", JSON.stringify(draft.advanced ?? { max_walltime_seconds: DEFAULT_ALLOCATION_WALLTIME_SECONDS, termination_grace_seconds: 30, warning_seconds: 120, poll_seconds: 15 }, null, 2));
          if (edited === undefined) throw new Cancelled();
          const advanced = JSON.parse(edited);
          if (!advanced || typeof advanced !== "object" || Array.isArray(advanced) || Object.keys(advanced).some((field) => !ADVANCED_FIELDS[field])) throw new Error("Unknown advanced allocation setting");
          buildDiscoveredProfiles({ ...draft, advanced }, result);
          draft.advanced = advanced;
        } else {
          const edited = await ui.editor("Edit review (JSON; remove target IDs to exclude partitions/types)", JSON.stringify({ description: draft.description, selected_targets: draft.selected_targets }, null, 2));
          if (edited === undefined) throw new Cancelled();
          const update = JSON.parse(edited);
          if (typeof update.description !== "string" || CONTROL_CHARACTERS.test(update.description) || !Array.isArray(update.selected_targets) || update.selected_targets.some((id: unknown) => typeof id !== "string" || !available[id])) throw new Error("Invalid edited review");
          const candidate: SetupDraft = { ...draft, description: update.description, selected_targets: update.selected_targets };
          buildDiscoveredProfiles(candidate, result);
          draft = candidate;
        }
        await saveDraft(draft, env);
      } catch (error) {
        if (error instanceof Cancelled || signal?.aborted) throw error;
        ui.notify(`Review edit not applied: ${error instanceof Error ? error.message : "invalid value"}`, "error");
      }
    }
    if (!await ui.confirm("Register discovered cluster targets?", "Atomically register the reviewed targets? No allocation or deployment is performed.")) throw new Cancelled();
    const committed = await commitSetupProfiles(draft, profiles, env);
    published.push(`Cluster ${draft.id} registered: ${profiles.map((profile) => profile.id).join(", ")}.\nProfiles: ${configPath}\nSubmit with wh_dispatch action=cluster_submit profile=<id>.${committed.draftRetained ? "\nDraft cleanup failed; the retained private draft cannot overwrite these targets." : ""}`);
    return published.join("\n\n");
  } catch (error) {
    const retained = consented && draft !== undefined && draft.revision > 0;
    if (error instanceof Cancelled || signal?.aborted) {
      published.push(retained ? `Setup paused at ${draft!.phase}; private draft retained. No target registered. Resume: /cluster-add ${draft!.id}` : "Cluster setup cancelled before consent; no credentials or profile were created.");
      return published.join("\n\n");
    }
    const message = error instanceof Error ? error.message : String(error);
    throw new SlurmClientError("CLUSTER_SETUP_FAILED", `${message}${retained ? ` Setup retained at ${draft!.phase}; resume /cluster-add ${draft!.id}.` : ""}`);
  }
}
