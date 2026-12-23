/** `wh ssh`: OpenSSH with a ProxyCommand that opens the tailcat connection on demand. */
import { chmodSync, existsSync, lstatSync, mkdirSync, readFileSync, realpathSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import { constants, homedir } from "node:os";
import { dirname, join } from "node:path";
import { requestSignal, WhApi, WhApiError } from "./api.ts";
import { configDir, resolveConnection, type Env } from "./config.ts";
import { runTailcat } from "./tailcat.ts";
import type { WorkerView } from "./types.ts";
import { matchWorkers, resolveWorker } from "./workers.ts";

/** A Unix socket path has at most 107 bytes; ssh needs `/ssh-`, 40 for `%C` and 17 for a temporary suffix. */
const MAX_CONTROL_DIR = 107 - 5 - 40 - 17;
/** File in which `ssh-proxy` leaves its error for `wh ssh`, see `runSsh`. */
const ERROR_FILE_VARIABLE = "WH_SSH_ERROR_FILE";

/** `code: message` on one line. */
export function errorText(error: unknown): string {
  const timeout = error instanceof DOMException && error.name === "TimeoutError";
  const message = timeout ? "the orchestrator did not answer in time" : error instanceof Error ? error.message : String(error);
  return `${error instanceof WhApiError ? `${error.code}: ` : ""}${message}`.replace(/\s*[\r\n]+\s*/g, " | ");
}

export function errorLine(error: unknown): string {
  return `wh: ${errorText(error)}`;
}

/** Creates the private directory of the shared connections. It lives on a tmpfs, so it can be gone after a reboot. */
function controlDir(env: Env): string {
  const uid = process.getuid!();
  const runtime = env.XDG_RUNTIME_DIR || `/run/user/${uid}`;
  const preferred = join(runtime, "worker-harness");
  const dir = existsSync(runtime) && Buffer.byteLength(preferred) <= MAX_CONTROL_DIR ? preferred : `/tmp/wh-${uid}`;
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const info = lstatSync(dir);
  if (!info.isDirectory() || info.uid !== uid) throw new Error(`${dir} is not a directory of this user`);
  if ((info.mode & 0o777) !== 0o700) chmodSync(dir, 0o700);
  return dir;
}

/** Options only, no `Host` line. `wh` is the absolute path of this program. */
function sshOptions(wh: string, env: Env): string {
  const command = /^[\w@+=:,./-]+$/.test(wh) ? wh : `'${wh.replaceAll("'", `'\\''`)}'`.replaceAll("%", "%%");
  // setsid: other commands share the connection, so stopping the process group of the command that opened it must not end the proxy.
  // Without the keepalives a restarted worker leaves a dead shared connection on which every command hangs.
  return `# Written by wh; edits are overwritten.
User wh
ProxyCommand setsid ${command} ssh-proxy %n
StrictHostKeyChecking no
UserKnownHostsFile /dev/null
LogLevel ERROR
ServerAliveInterval 10
ServerAliveCountMax 3
ControlMaster auto
ControlPersist 10m
ControlPath "${controlDir(env).replaceAll("%", "%%")}/ssh-%C"
`;
}

function readText(path: string): string | null {
  return existsSync(path) ? readFileSync(path, "utf8") : null;
}

/** Atomic, because other ssh processes read these files at any time. */
function replaceFile(path: string, content: string, mode: number): void {
  const temporary = `${path}.${process.pid}.tmp`;
  writeFileSync(temporary, content, { mode: 0o600 });
  // Not through writeFileSync, whose mode the umask reduces.
  chmodSync(temporary, mode);
  renameSync(temporary, path);
}

/** Writes `<configDir>/ssh_config` when it is missing or differs, and returns its path. */
export function writeSshConfig(wh: string, env: Env = process.env): string {
  const path = join(configDir(env), "ssh_config");
  const content = sshOptions(wh, env);
  if (readText(path) !== content) {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    replaceFile(path, content, 0o600);
  }
  return path;
}

/** Names starting with `wh-` in the `Host` lines of an ssh config. */
function whHosts(config: string): string[] {
  const lines = config.matchAll(/^[ \t]*Host(?:[ \t]*=[ \t]*|[ \t]+)(.+)$/gim);
  return [...lines].flatMap(([, patterns]) => patterns.replaceAll('"', "").split(/\s+/)).filter((pattern) => /^wh-/i.test(pattern));
}

/** Lets programs that call `ssh` themselves reach workers as `wh-<worker>`. Returns what to tell the user. */
export function installSshConfig(wh: string, env: Env = process.env): string {
  const include = writeSshConfig(wh, env);
  // `Match all` ends the block: the user's own global options below it keep applying to every host.
  // `ControlPersist no`: with it, ssh would discard the proxy's error messages, and only `wh ssh` can show them anyway.
  const block = `Host wh-*\n  ControlPersist no\n  Include ${/\s/.test(include) ? `"${include}"` : include}\nMatch all\n`;
  const link = join(env.HOME || homedir(), ".ssh", "config");
  if (!existsSync(link) && lstatSync(link, { throwIfNoEntry: false })) throw new Error(`${link} is a symlink that cannot be resolved; repair or remove it`);
  const current = readText(link);
  const start = current?.indexOf(block) ?? -1;
  // Entries above the block win over it.
  const taken = whHosts(start < 0 ? (current ?? "") : current!.slice(start + block.length));
  const warning = taken.length ? `\nWARNING: Host ${taken.join(", ")} in ${link} now also gets the worker options. Move these entries above the "Host wh-*" block to keep them unchanged.` : "";
  if (start >= 0) return `${link} already includes ${include}${warning}`;
  mkdirSync(dirname(link), { recursive: true, mode: 0o700 });
  // The file may be a symlink into a dotfiles repository; keep the link and the mode.
  const path = current === null ? link : realpathSync(link);
  replaceFile(path, current ? `${block}\n${current}` : block, current === null ? 0o600 : statSync(path).mode & 0o777);
  return `added Host wh-* to ${link}${warning}`;
}

/** Accepts the `wh-` prefix of the `Host wh-*` block; a worker really named `wh-...` wins. */
export async function resolveSshWorker(api: Pick<WhApi, "listWorkers">, name: string, signal?: AbortSignal): Promise<WorkerView> {
  const workers = await api.listWorkers(signal);
  const short = name.replace(/^wh-/i, "");
  const ref = matchWorkers(workers, name).length === 0 && matchWorkers(workers, short).length > 0 ? short : name;
  return resolveWorker({ listWorkers: async () => workers }, ref);
}

/** ProxyCommand: stdin and stdout belong to the tunnel, so everything else goes to stderr. Returns the exit code. */
export async function sshProxy(name: string, env: Env = process.env): Promise<number> {
  const controller = new AbortController();
  // ssh ends its proxy with SIGHUP.
  process.on("SIGHUP", () => controller.abort());
  process.on("SIGTERM", () => controller.abort());
  try {
    // ssh fails without this directory, and creates its socket only after the proxy has connected.
    controlDir(env);
    const api = new WhApi({ connection: () => resolveConnection(env) });
    const worker = await resolveSshWorker(api, name, requestSignal(controller.signal));
    await runTailcat({ api, workerId: worker.id, command: (address) => [address, "22"], stdio: "inherit", signal: controller.signal, env });
    return 0;
  } catch (error) {
    if (controller.signal.aborted) return 0;
    const line = errorLine(error);
    console.error(line);
    const file = env[ERROR_FILE_VARIABLE];
    // Gone once the command that opened the connection has ended; never create it again.
    if (file && existsSync(file)) writeFileSync(file, `${line}\n`);
    return 1;
  }
}

/** Runs `ssh` with the unchanged arguments and returns its exit code. */
export async function runSsh(args: string[], wh: string, env: Env = process.env): Promise<number> {
  const config = writeSshConfig(wh, env);
  // With ControlPersist, ssh sends the stderr of its ProxyCommand to /dev/null. The error comes back in a file.
  const errorFile = join(controlDir(env), `error-${crypto.randomUUID()}`);
  writeFileSync(errorFile, "", { mode: 0o600 });
  try {
    const child = Bun.spawn(["ssh", "-F", config, ...args], { env: { ...env, [ERROR_FILE_VARIABLE]: errorFile }, stdio: ["inherit", "inherit", "inherit"] });
    // The terminal sends Ctrl-C to ssh as well; stay until ssh has ended.
    process.on("SIGINT", () => {});
    for (const signal of ["SIGTERM", "SIGHUP"] as const) process.on(signal, () => child.kill(signal));
    await child.exited;
    if (child.exitCode === 255) process.stderr.write(readFileSync(errorFile, "utf8"));
    return child.exitCode ?? 128 + constants.signals[child.signalCode as NodeJS.Signals];
  } finally {
    rmSync(errorFile, { force: true });
  }
}
