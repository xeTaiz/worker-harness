/**
 * Runs `tailcat` clients towards the SSH listener of a worker.
 *
 * Two tailcat processes must never share a client key: the listener then breaks
 * the older one. So keys come from a pool (`wh-1`, `wh-2`, ... in
 * `<configDir>/tailcat/keys`), and an exclusive flock(2) on
 * `<configDir>/tailcat/<key>.lock` is held until tailcat has ended. PID files
 * would not do, because agent sandboxes may have their own PID namespaces.
 */
import { closeSync, constants, existsSync, mkdirSync, openSync, renameSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { requestSignal, type WhApi } from "./api.ts";
import { configDir, type Env } from "./config.ts";
import { tryFlock } from "./flock.ts";

const MAX_KEYS = 64;
/** The server stops a listener that was not requested for 24 h. */
const RENEW_MS = 3_600_000;
const KILL_AFTER_MS = 3000;
const STDERR_TAIL_CHARS = 4096;

export interface TailcatKey {
  name: string;
  /** `nodekey:<64 hex>`. */
  publicKey: string;
  /** Holds the lock; a child that inherits it holds the lock as well. */
  fd: number;
  release(): void;
}

/** This machine or the worker cannot make a direct connection. The ports of the worker may still be reachable through the orchestrator. */
export class DirectUnavailable extends Error {
  override name = "DirectUnavailable";
}

/** The setup script installs into ~/.local/bin, which need not be on PATH. */
function tailcatBinary(env: Env): string {
  const found = Bun.which("tailcat", { PATH: `${env.PATH ?? ""}:${join(env.HOME || homedir(), ".local", "bin")}` });
  if (!found) throw new DirectUnavailable("tailcat is not installed; run the Worker Harness setup command again");
  return found;
}

function tailcatEnv(env: Env): Env {
  return { ...env, XDG_CONFIG_HOME: configDir(env) };
}

async function publicKey(name: string, keysDir: string, env: Env): Promise<string> {
  const path = join(keysDir, `${name}.private.json`);
  const create = !existsSync(path);
  const temporary = join(keysDir, `.${name}.tmp`);
  const args = create ? ["genkey", "--client", "--force", `--key=${temporary}`] : [`--key=${name}`, "printpub"];
  const child = Bun.spawn([tailcatBinary(env), ...args], { env: tailcatEnv(env), stdin: "ignore", stdout: "pipe", stderr: "pipe" });
  const [stdout, stderr, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
  const key = /nodekey:[0-9a-f]{64}/.exec(stdout)?.[0];
  if (code !== 0 || !key) throw new Error(`tailcat cannot ${create ? "create" : "read"} the client key ${path}: ${stderr.trim() || `exit code ${code}`}`);
  // Renamed only when complete, so an interrupted genkey never leaves a broken key in the pool.
  if (create) renameSync(temporary, path);
  return key;
}

/** Takes the first key no other process holds, creating it when needed. */
export async function acquireKey(env: Env = process.env): Promise<TailcatKey> {
  const dir = join(configDir(env), "tailcat");
  const keysDir = join(dir, "keys");
  mkdirSync(keysDir, { recursive: true, mode: 0o700 });
  for (let n = 1; n <= MAX_KEYS; n++) {
    const name = `wh-${n}`;
    // Node opens files with O_CLOEXEC, so only a child that gets it explicitly inherits the lock.
    const fd = openSync(join(dir, `${name}.lock`), constants.O_RDWR | constants.O_CREAT, 0o600);
    if (!tryFlock(fd)) {
      closeSync(fd);
      continue;
    }
    try {
      return { name, publicKey: await publicKey(name, keysDir, env), fd, release: () => closeSync(fd) };
    } catch (error) {
      closeSync(fd);
      throw error;
    }
  }
  throw new Error(`Cannot lock a tailcat client key: all ${MAX_KEYS} lock files in ${dir} are held or cannot be locked`);
}

export interface TailcatOptions {
  api: WhApi;
  workerId: string;
  /** tailcat arguments after the key and relay options, e.g. `[address, "22"]`. */
  command: (address: string, derpmapUrl: string) => string[];
  /** stdin and stdout of tailcat. */
  stdio: "inherit" | "ignore";
  /** Ends tailcat; the call then resolves. */
  signal?: AbortSignal;
  /** Receives the stderr of tailcat as it arrives. */
  onStderr?: (text: string) => void;
  env?: Env;
}

function spawnTailcat(args: string[], stdio: TailcatOptions["stdio"], key: TailcatKey, env: Env) {
  // A separate session keeps Ctrl-C in the terminal away from a connection that other commands share.
  // tailcat inherits the lock, so its key stays taken until it has ended. The death signal ends it with a killed parent.
  const command = ["setpriv", "--pdeathsig", "KILL", tailcatBinary(env), `--key=${key.name}`, ...args];
  try {
    return Bun.spawn(command, { env: tailcatEnv(env), stdio: [stdio, stdio, "pipe", key.fd], detached: true });
  } catch (error) {
    throw new DirectUnavailable(`tailcat cannot be started: ${error instanceof Error ? error.message : String(error)}`, { cause: error });
  }
}

/** Gets access to the worker and runs tailcat until it ends. Rejects when access or tailcat fails. */
export async function runTailcat(options: TailcatOptions): Promise<void> {
  const { api, workerId, stdio, signal, env = process.env } = options;
  const key = await acquireKey(env);
  try {
    const access = await api.openSshAccess(workerId, key.publicKey, requestSignal(signal));
    signal?.throwIfAborted();
    const child = spawnTailcat([`--derpmap-url=${access.derpmap_url}`, ...options.command(access.address, access.derpmap_url)], stdio, key, env);
    // A failed renewal is retried an hour later, long before the listener expires.
    const renewal = setInterval(() => void api.openSshAccess(workerId, key.publicKey, requestSignal(signal)).catch(() => {}), RENEW_MS);
    let killTimer: Timer | undefined;
    const stop = () => {
      child.kill("SIGTERM");
      killTimer = setTimeout(() => child.kill("SIGKILL"), KILL_AFTER_MS);
    };
    signal?.addEventListener("abort", stop, { once: true });
    try {
      let stderr = "";
      const decoder = new TextDecoder();
      for await (const chunk of child.stderr) {
        const text = decoder.decode(chunk, { stream: true });
        stderr = (stderr + text).slice(-STDERR_TAIL_CHARS);
        options.onStderr?.(text);
      }
      const code = await child.exited;
      if (code !== 0 && !signal?.aborted) throw new DirectUnavailable(`tailcat failed: ${stderr.trim() || `exit code ${code}`}`);
    } finally {
      signal?.removeEventListener("abort", stop);
      clearTimeout(killTimer);
      clearInterval(renewal);
    }
  } finally {
    key.release();
  }
}
