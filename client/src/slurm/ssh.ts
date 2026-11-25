import { spawn } from "node:child_process";
import { posix } from "node:path";

/** A login-node destination: an SSH alias plus an optional managed config file. */
export interface SshConnection { ssh_host: string; ssh_config_file?: string }
export interface TransportOptions {
  timeout_ms?: number;
  /** Maximum stdout bytes (default 2 MiB); stderr retains only its most recent 8 KiB. */
  max_bytes?: number;
  signal?: AbortSignal;
}
/** Runs a bash script on the login node and resolves with its stdout. */
export type SlurmTransport = (connection: SshConnection, script: string, stdin?: string, options?: TransportOptions) => Promise<string>;

export class SlurmClientError extends Error {
  constructor(readonly code: string, message: string, readonly evidence?: unknown) {
    super(`${code}: ${message}`);
    this.name = "SlurmClientError";
  }
}

export function shellQuote(value: string): string {
  if (value.includes("\0")) throw new SlurmClientError("INVALID_SHELL_VALUE", "NUL is not permitted");
  return "'" + value.replace(/'/g, "'\\''") + "'";
}

/** Remote helper scripts are Python 3.9 compatible and receive data only as argv/stdin. */
export const py = (source: string, args: string[] = []): string => `python3 -c ${shellQuote(source)} ${args.map(shellQuote).join(" ")}`.trimEnd();

const SSH_HOST = /^(?:[A-Za-z0-9_][A-Za-z0-9_.-]*@)?[A-Za-z0-9][A-Za-z0-9_.-]*$/;
const STDERR_RETAIN_BYTES = 8 * 1024;
const DIAGNOSTIC_TAIL_BYTES = 4 * 1024;

/**
 * Strict, non-interactive OpenSSH argv. No local shell joins arguments: user SSH
 * aliases keep their normal ProxyJump/ControlMaster configuration.
 */
export function sshArgs(connection: SshConnection, script: string): string[] {
  if (!SSH_HOST.test(connection.ssh_host)) throw new SlurmClientError("INVALID_SSH_ALIAS", "unsupported SSH destination");
  const configFile = connection.ssh_config_file;
  if (configFile !== undefined && (
    typeof configFile !== "string" || !posix.isAbsolute(configFile) || /[\u0000-\u001f\u007f]/.test(configFile) ||
    configFile.split("/").some((part) => part === "." || part === "..") || posix.normalize(configFile) === "/"
  )) throw new SlurmClientError("INVALID_SSH_CONFIG_FILE", "expected an absolute POSIX SSH configuration path without traversal, control characters or filesystem root");
  return [
    ...(configFile === undefined ? [] : ["-F", configFile]),
    "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=10",
    "--", connection.ssh_host, `bash -c ${shellQuote(script)}`,
  ];
}

/** Rolling fixed-size tail buffer, even when one chunk exceeds the retention size. */
class Tail {
  private buffer = Buffer.allocUnsafe(STDERR_RETAIN_BYTES);
  private size = 0;
  push(chunk: Buffer): void {
    if (chunk.length >= STDERR_RETAIN_BYTES) {
      chunk.copy(this.buffer, 0, chunk.length - STDERR_RETAIN_BYTES);
      this.size = STDERR_RETAIN_BYTES;
      return;
    }
    const keep = Math.min(this.size, STDERR_RETAIN_BYTES - chunk.length);
    if (keep !== this.size) this.buffer.copyWithin(0, this.size - keep, this.size);
    chunk.copy(this.buffer, keep);
    this.size = keep + chunk.length;
  }
  get empty(): boolean { return this.size === 0; }
  text(): string { return this.buffer.toString("utf8", Math.max(0, this.size - DIAGNOSTIC_TAIL_BYTES), this.size); }
}

/** Production transport: local `ssh` with bounded stdout and stderr. */
export const sshTransport: SlurmTransport = (connection, script, stdin = "", options = {}) => {
  let args: string[];
  try { args = sshArgs(connection, script); } catch (error) { return Promise.reject(error); }
  const { promise, resolve, reject } = Promise.withResolvers<string>();
  const child = spawn("ssh", args, { stdio: ["pipe", "pipe", "pipe"], signal: options.signal });
  const chunks: Buffer[] = [];
  const stdoutLimit = options.max_bytes ?? 2 * 1024 * 1024;
  const stderr = new Tail();
  let stdoutSize = 0, failed = false;
  const fail = (error: Error) => { if (!failed) { failed = true; child.kill("SIGKILL"); reject(error); } };
  const timer = setTimeout(() => fail(new SlurmClientError("SSH_TIMEOUT", "local SSH timed out; the remote effect is uncertain")), options.timeout_ms ?? 60_000);
  child.stdout.on("data", (chunk: Buffer) => {
    if (failed) return;
    stdoutSize += chunk.length;
    if (stdoutSize > stdoutLimit) fail(new SlurmClientError("SSH_OUTPUT_LIMIT", `SSH stdout exceeded its ${stdoutLimit}-byte bound${stderr.empty ? "" : `; stderr tail:\n${stderr.text()}`}`));
    else chunks.push(chunk);
  });
  child.stderr.on("data", (chunk: Buffer) => { if (!failed) stderr.push(chunk); });
  child.on("error", fail);
  child.stdin.on("error", (error: NodeJS.ErrnoException) => { if (error.code !== "EPIPE") fail(error); });
  child.on("close", (code) => {
    clearTimeout(timer);
    if (failed) return;
    if (code !== 0) reject(new SlurmClientError("SSH_COMMAND_FAILED", `SSH exited ${code}; stderr tail:\n${stderr.text()}`, { stdout: Buffer.concat(chunks).toString("utf8"), exit_code: code }));
    else resolve(Buffer.concat(chunks).toString("utf8"));
  });
  child.stdin.end(stdin);
  return promise;
};
