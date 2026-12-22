/**
 * Wizard-managed SSH material: one shared Ed25519 key, a managed known_hosts and
 * one per-cluster config that includes the user's normal SSH configuration.
 * Nothing here connects to a remote host; `ssh -G` only evaluates local config.
 */
import { spawn } from "node:child_process";
import { constants, type Stats } from "node:fs";
import { chmod, lstat, mkdir, open, readdir, realpath, rename, rm, stat } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { dirname, join } from "node:path";
import { isIP } from "node:net";
import { secretsDir } from "../config.ts";
import { resolveClusterConfigPath, type ClusterProfile, type Environment } from "./profiles.ts";
import { shellQuote } from "./ssh.ts";

export type Connection = { kind: "alias"; alias: string } | { kind: "direct"; hostname: string; user: string; port: number; jump?: string };
export const CONTROL_CHARACTERS = /[\u0000-\u001f\u007f]/;
// OpenSSH expands % tokens in IdentityFile; %% means a literal percent.
const sshPath = (text: string) => '"' + text.replace(/%/g, "%%").replace(/\\/g, "\\\\").replace(/"/g, '\\"') + '"';
const includePath = sshPath;
function validPublicKey(text: string | undefined): text is string {
  if (!text || CONTROL_CHARACTERS.test(text) || !/^ssh-ed25519 [A-Za-z0-9+/]+={0,2}(?: .*)?$/.test(text)) return false;
  const blob = Buffer.from(text.split(" ")[1]!, "base64");
  return blob.length === 51 && blob.readUInt32BE(0) === 11 && blob.subarray(4, 15).toString() === "ssh-ed25519" && blob.readUInt32BE(15) === 32;
}

export async function exists(path: string): Promise<boolean> {
  try { await lstat(path); return true; } catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return false; throw error; }
}
/** Refuse symlink destinations, including parent directories, before writing secrets. */
export async function safeDirectory(path: string, create = true): Promise<void> {
  const parent = dirname(path);
  if (parent !== path) await safeDirectory(parent, create);
  try {
    const info = await lstat(path);
    if (!info.isDirectory() || info.isSymbolicLink()) throw new Error(`Unsafe configuration directory: ${path}`);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT" || !create) throw error;
    try { await mkdir(path, { mode: 0o700 }); }
    catch (race) { if ((race as NodeJS.ErrnoException).code !== "EEXIST") throw race; await safeDirectory(path, false); }
  }
}
export async function safeRead(path: string): Promise<string | undefined> {
  let file;
  try { file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined; throw error; }
  try {
    if (!(await file.stat()).isFile()) throw new Error(`Not a regular configuration file: ${path}`);
    return await file.readFile("utf8");
  } finally { await file.close(); }
}
export async function privateFile(path: string, contents: string | Buffer): Promise<void> {
  const file = await open(path, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
  try { await file.writeFile(contents); await file.sync(); } finally { await file.close(); }
}

export async function privateRead(path: string): Promise<Buffer> {
  await safeDirectory(dirname(path), false);
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const info = await file.stat();
    if (!info.isFile() || info.uid !== process.getuid?.() || (info.mode & 0o077) !== 0) throw new Error(`Expected a user-owned private regular file (0600): ${path}`);
    return await file.readFile();
  } finally { await file.close(); }
}

/** No terminal or agent prompts, including for encrypted private keys. */
function keyOutput(args: string[]): Promise<string | undefined> {
  const { promise, resolve, reject } = Promise.withResolvers<string | undefined>();
  const child = spawn("ssh-keygen", args, { stdio: ["ignore", "pipe", "ignore"] });
  let output = "";
  const timer = setTimeout(() => { child.kill("SIGKILL"); reject(new Error("SSH key validation timed out")); }, 10_000);
  child.stdout.on("data", (part) => {
    output += part.toString();
    if (output.length > 16_384) child.kill("SIGKILL");
  });
  child.once("error", () => { clearTimeout(timer); reject(new Error("Could not start ssh-keygen; install OpenSSH locally")); });
  child.once("close", (code) => { clearTimeout(timer); resolve(code === 0 && output.length <= 16_384 ? output.trim() : undefined); });
  return promise;
}

export async function validateKey(key: string): Promise<{ publicKey: string; encrypted: boolean }> {
  const privateKey = (await privateRead(key)).toString("utf8");
  const publicKey = (await privateRead(key + ".pub")).toString("utf8").trim();
  if (!validPublicKey(publicKey)) throw new Error(`Invalid public key at ${key}.pub; no key contents were published`);
  const derived = await keyOutput(["-y", "-P", "", "-f", key]);
  if (derived !== undefined) {
    if (!validPublicKey(derived) || derived.split(" ").slice(0, 2).join(" ") !== publicKey.split(" ").slice(0, 2).join(" ")) throw new Error(`Private and public key do not match: ${key}`);
    return { publicKey, encrypted: false };
  }
  // Validate the public blob embedded in the encrypted OpenSSH envelope, not
  // `ssh-keygen -l -f private`: that command can fall back to the .pub sidecar.
  // Full encrypted payload integrity is only provable when the user unlocks it.
  const envelope = privateKey.match(/^-----BEGIN OPENSSH PRIVATE KEY-----\r?\n([A-Za-z0-9+/=\r\n]+)-----END OPENSSH PRIVATE KEY-----\r?\n?$/);
  if (!envelope) throw new Error(`Cannot validate encrypted SSH key: ${key}`);
  const bytes = Buffer.from(envelope[1]!.replace(/\s/g, ""), "base64");
  let offset = 15;
  const field = (): Buffer => {
    if (offset + 4 > bytes.length) throw new Error(`Invalid encrypted SSH key envelope: ${key}`);
    const size = bytes.readUInt32BE(offset);
    offset += 4;
    if (size > bytes.length - offset) throw new Error(`Invalid encrypted SSH key envelope: ${key}`);
    const value = bytes.subarray(offset, offset + size);
    offset += size;
    return value;
  };
  if (bytes.subarray(0, 15).toString() !== "openssh-key-v1\0") throw new Error(`Invalid encrypted SSH key envelope: ${key}`);
  const cipher = field().toString();
  const kdf = field().toString();
  const options = field();
  if (cipher === "none" || !cipher || kdf !== "bcrypt" || options.length < 8 || offset + 4 > bytes.length || bytes.readUInt32BE(offset) !== 1) throw new Error(`Cannot validate encrypted SSH key: ${key}`);
  offset += 4;
  const embedded = field();
  const encrypted = field();
  if (offset !== bytes.length || encrypted.length < 16 || !embedded.equals(Buffer.from(publicKey.split(" ")[1]!, "base64"))) throw new Error(`Encrypted private and public key do not match: ${key}`);
  return { publicKey, encrypted: true };
}

/** Per-machine cluster key file name inside the agent-secrets directory. */
export const CLUSTER_KEY_NAME = "worker-harness-cluster.ed25519";

/**
 * Secret material (the cluster key pair) lives in `${AGENT_SECRETS_DIR:-~/.config/agent-secrets}`;
 * managed configs, known_hosts, drafts and lock files stay next to clusters.json.
 * `legacyKey` is the pre-agent-secrets location, read only by the one-time migration.
 */
export function sshLayout(env: Environment): { configPath: string; directory: string; ssh: string; keyDir: string; key: string; legacyKey: string; trust: string; home: string } {
  const configPath = resolveClusterConfigPath(env);
  const home = env.HOME;
  if (configPath.includes("${") || !home || !home.startsWith("/") || CONTROL_CHARACTERS.test(home) || /[\[\]*?]/.test(home) || home.includes("${")) throw new Error("Managed SSH requires an absolute HOME without glob/environment expansion, and a config path without ${...} references");
  const keyDir = secretsDir(env);
  if (!keyDir.startsWith("/") || CONTROL_CHARACTERS.test(keyDir) || /[\[\]*?]/.test(keyDir) || keyDir.includes("${")) throw new Error("Managed SSH requires an absolute AGENT_SECRETS_DIR without glob/environment expansion");
  const directory = dirname(configPath);
  const ssh = join(directory, "ssh");
  return { configPath, directory, ssh, keyDir, key: join(keyDir, CLUSTER_KEY_NAME), legacyKey: join(directory, "id_ed25519"), trust: join(directory, "known_hosts"), home };
}

export async function withConfigLock<T>(env: Environment, work: () => Promise<T>): Promise<T> {
  const { configPath, directory } = sshLayout(env);
  await safeDirectory(directory);
  const lockPath = configPath + ".lock";
  let lock;
  try { lock = await open(lockPath, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600); }
  catch { throw new Error(`Configuration is locked or lock path is unsafe: ${lockPath}. Retry after the other writer finishes; do not remove an active lock.`); }
  // Different WH_CLUSTER_CONFIG filenames can intentionally share a dirname
  // and therefore one known_hosts. Serialize that shared trust too.
  const sharedLockPath = join(directory, ".ssh-setup.lock");
  let sharedLock;
  try {
    try { sharedLock = await open(sharedLockPath, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600); }
    catch { throw new Error(`Shared SSH configuration is locked or unsafe: ${sharedLockPath}. Retry after the other writer finishes.`); }
    return await work();
  } finally {
    if (sharedLock) { await sharedLock.close(); await rm(sharedLockPath); }
    await lock.close();
    await rm(lockPath);
  }
}

async function initializeTrust(env: Environment): Promise<void> {
  const { directory, ssh, trust } = sshLayout(env);
  await safeDirectory(ssh);
  await chmod(directory, 0o700);
  await chmod(ssh, 0o700);
  if (!await exists(trust)) await privateFile(trust, "");
  // Never truncate, replace or import trust. OpenSSH appends verified hosts.
  await privateRead(trust);
}

async function ensureSharedKey(env: Environment): Promise<{ key: string; publicKey: string; encrypted: boolean }> {
  const { keyDir, key } = sshLayout(env);
  await safeDirectory(keyDir);
  await chmod(keyDir, 0o700);
  if (await exists(key)) return { key, ...await validateKey(key) };
  if (await exists(key + ".pub")) throw new Error(`Shared public key exists without its private key: ${key}. Nothing was overwritten.`);
  // Generate off-destination, then publish with O_EXCL: ssh-keygen itself
  // must never be allowed to overwrite an unexpected destination.
  const temporary = join(keyDir, `.key-${randomUUID()}`);
  try {
    await keygen(temporary);
    await chmod(temporary, 0o600);
    await chmod(temporary + ".pub", 0o600);
    await validateKey(temporary);
    await privateFile(key, await privateRead(temporary));
    await privateFile(key + ".pub", await privateRead(temporary + ".pub"));
  } finally { await rm(temporary, { force: true }); await rm(temporary + ".pub", { force: true }); }
  return { key, ...await validateKey(key) };
}
function keygen(path: string): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  // Never put a passphrase, token or private key in logs/model context.
  const child = spawn("ssh-keygen", ["-q", "-t", "ed25519", "-N", "", "-C", "worker-harness dedicated cluster key", "-f", path], { stdio: "ignore" });
  const timer = setTimeout(() => { child.kill("SIGKILL"); reject(new Error("ssh-keygen timed out")); }, 30_000);
  child.once("error", () => { clearTimeout(timer); reject(new Error("Could not start ssh-keygen; install OpenSSH locally")); });
  child.once("close", (code) => { clearTimeout(timer); code === 0 ? resolve() : reject(new Error("ssh-keygen failed; no profile was saved")); });
  return promise;
}
/**
 * One-time move of a key pair generated before keys lived in agent-secrets
 * (`<clusters.json dir>/id_ed25519`). Order keeps every managed config usable:
 * publish the pair at the new path (0600, directory 0700), point each
 * `ssh/<id>/config` at it, and only then delete the legacy pair. A different
 * key already at the new path is never overwritten: nothing moves and the
 * error names both paths. The public half is derived from the private key
 * (the old `.pub` may be missing or world-readable); only an encrypted key
 * needs its `.pub`, and then it must match the embedded public blob.
 */
async function migrateLegacyKeyLocked(env: Environment): Promise<boolean> {
  const { ssh, keyDir, key, legacyKey } = sshLayout(env);
  const legacyPrivate = await exists(legacyKey);
  if (!legacyPrivate && !await exists(legacyKey + ".pub")) return false;
  if (!legacyPrivate) throw new Error(`Legacy cluster public key ${legacyKey}.pub has no private key; move or delete it by hand. Nothing was moved.`);
  const privateKey = await privateRead(legacyKey);
  const sidecar = (await safeRead(legacyKey + ".pub"))?.trim();
  const derived = await keyOutput(["-y", "-P", "", "-f", legacyKey]);
  const blob = (text: string) => text.split(" ").slice(0, 2).join(" ");
  if (derived === undefined && sidecar === undefined) throw new Error(`Legacy cluster key ${legacyKey} is encrypted and has no .pub; restore ${legacyKey}.pub, then retry. Nothing was moved.`);
  if (derived !== undefined && sidecar !== undefined && blob(derived) !== blob(sidecar)) throw new Error(`Legacy cluster key ${legacyKey} and its .pub do not match. Nothing was moved.`);
  // Keep the sidecar's comment when it matches; an encrypted key is checked against its envelope below.
  const publicKey = sidecar ?? derived!;
  if (!validPublicKey(publicKey)) throw new Error(`Invalid legacy public key for ${legacyKey}. Nothing was moved.`);
  await safeDirectory(keyDir);
  await chmod(keyDir, 0o700);
  if (await exists(key) || await exists(key + ".pub")) {
    const same = await exists(key) && await exists(key + ".pub")
      && privateKey.equals(await privateRead(key))
      && blob((await privateRead(key + ".pub")).toString("utf8").trim()) === blob(publicKey);
    if (!same) {
      throw new Error(`Two different cluster keys exist: ${legacyKey} (legacy) and ${key}. Keep the one the clusters authorize, delete the other, then retry. Nothing was moved.`);
    }
    await validateKey(key);
  } else {
    await privateFile(key, privateKey);
    await privateFile(key + ".pub", publicKey + "\n");
    try {
      await validateKey(key);
    } catch (error) {
      // Nothing references the new pair yet: undo this copy so a retry starts clean.
      await rm(key, { force: true });
      await rm(key + ".pub", { force: true });
      throw error;
    }
  }
  const from = `  IdentityFile ${sshPath(legacyKey)}`;
  const to = `  IdentityFile ${sshPath(key)}`;
  let entries: string[] = [];
  try { entries = await readdir(ssh); } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  for (const id of entries) {
    const path = join(ssh, id, "config");
    const text = await safeRead(path);
    if (text === undefined || !text.split("\n").includes(from)) continue;
    const temporary = join(ssh, id, `.config-${randomUUID()}.tmp`);
    try {
      await privateFile(temporary, text.split("\n").map((line) => line === from ? to : line).join("\n"));
      await rename(temporary, path);
    } finally { await rm(temporary, { force: true }); }
  }
  await rm(legacyKey);
  await rm(legacyKey + ".pub", { force: true });
  return true;
}

/**
 * Move a legacy cluster key into agent-secrets if one is left; a no-op (two lstat
 * calls, no lock) once migrated. Returns whether anything moved.
 */
export async function migrateLegacyClusterKey(env: Environment): Promise<boolean> {
  let layout;
  try { layout = sshLayout(env); } catch { return false; }
  if (!await exists(layout.legacyKey) && !await exists(layout.legacyKey + ".pub")) return false;
  return withConfigLock(env, () => migrateLegacyKeyLocked(env));
}

/** An Include is checked as user configuration, unlike OpenSSH's implicit system defaults. */
export async function inspectSystemSshConfig(
  path = "/etc/ssh/ssh_config",
  inspect: (path: string) => Promise<Pick<Stats, "uid" | "mode" | "isFile">> = stat,
): Promise<{ includePath?: string; warning?: string }> {
  try {
    const resolved = await realpath(path);
    const info = await inspect(resolved);
    if (info.isFile() && (info.uid === 0 || info.uid === process.getuid?.()) && (info.mode & 0o022) === 0) {
      return { includePath: resolved };
    }
  } catch {
    // Missing/unreadable system config is also not a safe explicit Include.
  }
  return {
    warning: `Warning: system SSH defaults from ${path} were not inherited: the resolved file is missing, inaccessible, non-regular, owned by neither root nor the current user, or group/world-writable. Put required site settings in your normal ~/.ssh/config. SSH ownership and permission checks have not been weakened.`,
  };
}

function managedConfig(connection: Connection, alias: string, home: string, systemConfig: string | undefined, key?: string, trust?: string, restrictIdentity = true): string {
  const lines = [`Host ${alias}`, ...(key ? [`  IdentityFile ${sshPath(key)}`, ...(restrictIdentity ? ["  IdentitiesOnly yes"] : [])] : []), ...(trust ? [`  UserKnownHostsFile ${sshPath(trust)}`] : [])];
  if (connection.kind === "direct") {
    lines.push(`  HostName ${connection.hostname}`, `  User ${connection.user}`, `  Port ${connection.port}`);
    if (connection.jump) lines.push(`  ProxyJump ${connection.jump}`);
  }
  // Reset Host context before Include: aliases inside the user's file still match.
  lines.push("Host *", `  Include ${includePath(join(home, ".ssh", "config"))}`);
  if (systemConfig) lines.push("Host *", `  Include ${includePath(systemConfig)}`);
  lines.push("");
  return lines.join("\n");
}

/** Bounded local config evaluation; never opens an SSH transport. */
async function localSshSettings(args: string[]): Promise<Record<string, string>> {
  const output = await new Promise<string>((resolve, reject) => {
    const child = spawn("ssh", args, { stdio: ["ignore", "pipe", "ignore"] });
    let text = "";
    const timer = setTimeout(() => { child.kill("SIGKILL"); reject(new Error("Local ssh -G evaluation timed out")); }, 10_000);
    child.stdout.on("data", (part) => { text += part.toString(); if (text.length > 262_144) child.kill("SIGKILL"); });
    child.once("error", () => { clearTimeout(timer); reject(new Error("Could not evaluate local SSH settings; install OpenSSH")); });
    child.once("close", (code) => { clearTimeout(timer); code === 0 && text.length <= 262_144 ? resolve(text) : reject(new Error("Local ssh -G failed; correct your normal SSH configuration")); });
  });
  const settings: Record<string, string> = {};
  for (const line of output.split("\n")) {
    const space = line.indexOf(" ");
    if (space > 0 && settings[line.slice(0, space)] === undefined) settings[line.slice(0, space)] = line.slice(space + 1);
  }
  return settings;
}

/** Local config evaluation only: no connection, trust import or authentication. */
export async function resolveSetupSsh(destination: string, _env: Environment): Promise<{ connection: Connection; alias: string }> {
  if (!/^(?:[A-Za-z0-9_][A-Za-z0-9_.-]*@)?[A-Za-z0-9][A-Za-z0-9_.-]*$/.test(destination)) throw new Error("Use an SSH alias or user@hostname; put ports and jump hosts in normal SSH configuration.");
  // Match the operator's ordinary terminal: -F would suppress system defaults,
  // and HOME does not redirect OpenSSH's passwd-based user-config lookup.
  const settings = await localSshSettings(["-G", destination]);
  if (!settings.hostname || !settings.user || !/^\d+$/.test(settings.port ?? "")) throw new Error("ssh -G did not resolve a hostname, user and port");
  if (!destination.includes("@")) return { connection: { kind: "alias", alias: destination }, alias: destination };
  const hostname = settings.hostname;
  const user = settings.user;
  const port = Number(settings.port);
  const jump = settings.proxyjump === "none" ? undefined : settings.proxyjump;
  if ((!isIP(hostname) && !/^[A-Za-z0-9][A-Za-z0-9_.-]*$/.test(hostname)) || !/^[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(user) || port < 1 || port > 65535 || (jump && !/^[A-Za-z0-9_][A-Za-z0-9_.@:[\],-]*$/.test(jump))) throw new Error("Resolved SSH destination is not safe for a managed config; use a normal SSH alias instead");
  // Keep the original Host match for normal alias/hostname options even when
  // the operator supplied an explicit user; only resolved connection fields
  // precede the normal config Include.
  return { connection: { kind: "direct", hostname, user, port, ...(jump ? { jump } : {}) }, alias: destination.split("@").at(-1)! };
}

/** Check the actual managed destination, including hashed entries and custom ports. */
async function hasSharedHostTrust(profile: Pick<ClusterProfile, "ssh_host" | "ssh_config_file">, trust: string): Promise<boolean> {
  try {
    const settings = await localSshSettings(["-G", "-F", profile.ssh_config_file!, profile.ssh_host]);
    const hostname = settings.hostname;
    const port = Number(settings.port);
    if (!hostname || !Number.isInteger(port) || port < 1 || port > 65535) return false;
    // OpenSSH uses HostKeyAlias verbatim rather than adding the port to it.
    const alias = settings.hostkeyalias;
    const lookup = alias && alias !== "none" ? alias : port === 22 ? hostname : `[${hostname}]:${port}`;
    return Boolean(await keyOutput(["-F", lookup, "-f", trust]));
  } catch {
    // An unprovable lookup must not hide the explicit fingerprint-verification step.
    return false;
  }
}

export async function sshInstructions(profiles: Pick<ClusterProfile, "id" | "ssh_host" | "ssh_config_file">[], result: { key: string }, env: Environment, forceTrust = false): Promise<string[]> {
  const { trust } = sshLayout(env);
  const instructions: string[] = [];
  for (const profile of profiles) {
    const bootstrap = join(dirname(profile.ssh_config_file!), "bootstrap_config");
    instructions.push([
      "```sh",
      // Bootstrap may authenticate with an old key: copy-id's default filter
      // would mistake that success for the shared key already being installed.
      `ssh-copy-id -f -F ${shellQuote(bootstrap)} -i ${shellQuote(result.key + ".pub")} -o StrictHostKeyChecking=ask ${shellQuote(profile.ssh_host)}`,
      "```",
    ].join("\n"));
    if (forceTrust || !await hasSharedHostTrust(profile, trust)) {
      instructions.push([
        "```sh",
        `ssh -F ${shellQuote(bootstrap)} -o StrictHostKeyChecking=ask ${shellQuote(profile.ssh_host)} true`,
        "```",
      ].join("\n"));
    }
  }
  return instructions;
}

export interface ManagedCredential { key: string; publicKey: string; encrypted: boolean; warning?: string }

/** `<config dir>/ssh/<id>/config`: the per-cluster SSH config the transport uses with `-F`. */
export function managedConfigPath(env: Environment, id: string): string {
  return join(sshLayout(env).ssh, id, "config");
}

export function sharedKeyPaths(env: Environment): { key: string; trust: string } {
  const { key, trust } = sshLayout(env);
  return { key, trust };
}

/**
 * Ensure the shared key, the managed known_hosts and this cluster's managed config
 * (plus a bootstrap config without the key restriction for the first `ssh-copy-id`).
 * Existing files are verified, never overwritten.
 */
export async function prepareManagedConnection(id: string, connection: Connection, alias: string, env: Environment): Promise<ManagedCredential> {
  return withConfigLock(env, async () => {
    const { ssh, key, trust, home } = sshLayout(env);
    await migrateLegacyKeyLocked(env);
    await initializeTrust(env);
    const result = await ensureSharedKey(env);
    const target = join(ssh, id);
    if (await exists(target)) await safeDirectory(target, false);
    const system = await inspectSystemSshConfig();
    const config = managedConfig(connection, alias, home, system.includePath, key, trust);
    const bootstrap = managedConfig(connection, alias, home, system.includePath, undefined, trust);
    const existingConfig = await safeRead(join(target, "config"));
    const existingBootstrap = await safeRead(join(target, "bootstrap_config"));
    if (existingConfig !== undefined || existingBootstrap !== undefined) {
      if (existingConfig !== config || existingBootstrap !== bootstrap) throw new Error("Saved managed SSH configuration changed; no file was overwritten");
    } else {
      if (await exists(target)) throw new Error(`SSH destination already exists: ${target}; no file was overwritten`);
      await mkdir(target, { mode: 0o700 });
      try {
        await privateFile(join(target, "config"), config);
        await privateFile(join(target, "bootstrap_config"), bootstrap);
      } catch (error) { await rm(target, { recursive: true, force: true }); throw error; }
    }
    return { ...result, ...(system.warning ? { warning: system.warning } : {}) };
  });
}

/** Atomic private JSON replace (temporary file + rename). */
export async function replacePrivateJson(path: string, value: unknown): Promise<void> {
  const temporary = join(dirname(path), `.setup-${randomUUID()}.tmp`);
  try {
    await privateFile(temporary, JSON.stringify(value, null, 2) + "\n");
    await rename(temporary, path);
  } finally { await rm(temporary, { force: true }); }
}
