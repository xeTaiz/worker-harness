/**
 * Direct forwards: a port of a worker on 127.0.0.1 of this machine, through
 * `tailcat forward` with the same access as `wh ssh`.
 *
 * `tailcat forward` keeps listening when the worker is gone, and it does not
 * find a restarted listener again. So a second mapping leads to a port of the
 * worker on which nothing listens: the worker refuses a connection there at
 * once, while a dead connection stays silent. The forwarded service itself is
 * never probed, because some services take only one connection.
 */
import { connect, createServer } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { WhApiError, type WhApi } from "./api.ts";
import type { Env } from "./config.ts";
import { isThisMachine } from "./machine.ts";
import { errorText } from "./ssh.ts";
import { DirectUnavailable, runTailcat } from "./tailcat.ts";
import type { WorkerView } from "./types.ts";

const LOOPBACK = "127.0.0.1";
/** tcpmux: reserved and unused. */
const PROBE_PORT = 1;

const TIMING = {
  /** From the start of tailcat until the worker answers. */
  readyMs: 10_000,
  probeMs: 15_000,
  /** Below 10 s, after which tailcat closes a connection it could not make. */
  probeTimeoutMs: 8000,
  retryMs: 2000,
  /** A connection that stays down this long is lost. */
  reconnectMs: 300_000,
};

export interface ForwardOptions {
  api: WhApi;
  worker: WorkerView;
  remotePort: number;
  /** The worker shares the loopback of this machine: its service needs the remote port itself, so the forward never takes it. */
  sameHost?: boolean;
  /** Reserves a local port for this forward; false when it must not be used. */
  claimPort?: (port: number) => boolean;
  /** Cancels the start; a started forward ends with `stop()`. */
  signal?: AbortSignal;
  env?: Env;
  timing?: Partial<typeof TIMING>;
}

export interface Forward {
  worker: WorkerView;
  remotePort: number;
  localPort: number;
  url: string;
  /** The last error while the connection is down; null while the worker answers. */
  readonly downReason: string | null;
  /** Settles when tailcat has ended: resolves after `stop()`, rejects when the connection is lost for good. */
  done: Promise<void>;
  stop(): Promise<void>;
}

/** tailcat holds a local port that this forward must not use. */
class PortRefused extends Error {}

function portFree(port: number): Promise<boolean> {
  const { promise, resolve } = Promise.withResolvers<boolean>();
  const server = createServer();
  server.once("error", () => resolve(false));
  server.listen({ port, host: LOOPBACK, exclusive: true }, () => server.close(() => resolve(true)));
  return promise;
}

/** Whether the worker answers on the probe port. */
function probe(port: number, timeoutMs: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) return Promise.resolve(false);
  const { promise, resolve } = Promise.withResolvers<boolean>();
  let connected = false;
  const socket = connect({ port, host: LOOPBACK });
  const settle = (answered: boolean) => {
    clearTimeout(timer);
    signal.removeEventListener("abort", silent);
    socket.destroy();
    resolve(answered);
  };
  const silent = () => settle(false);
  const timer = setTimeout(silent, timeoutMs);
  signal.addEventListener("abort", silent, { once: true });
  socket.on("connect", () => (connected = true));
  socket.on("data", () => settle(true));
  socket.on("end", () => settle(true));
  socket.on("error", () => settle(connected));
  return promise;
}

/** Runs tailcat once. Resolves when `signal` aborts, rejects when the connection cannot be made or breaks. */
async function runOnce(
  { api, worker, remotePort, env }: ForwardOptions,
  timing: typeof TIMING,
  localPort: number,
  signal: AbortSignal,
  acceptPort: (localPort: number) => boolean,
  onReady: (localPort: number) => void,
): Promise<void> {
  const attempt = new AbortController();
  let failure: Error | undefined;
  const fail = (error: Error) => {
    failure = error;
    attempt.abort();
  };
  const check = (port: number) => probe(port, timing.probeTimeoutMs, attempt.signal);
  const watch = async (port: number, probePort: number) => {
    // Without the map tailcat cannot connect, but closes connections at once, which looks like an answer.
    const map = await fetch(derpmapUrl, { signal: attempt.signal }).catch(() => null);
    if (attempt.signal.aborted) return;
    if (!map?.ok) return fail(new DirectUnavailable(`the relay map ${derpmapUrl} cannot be loaded`));
    while (!(await check(probePort))) if (attempt.signal.aborted) return;
    if (attempt.signal.aborted) return;
    clearTimeout(readyTimer);
    onReady(port);
    for (;;) {
      await sleep(timing.probeMs, undefined, { signal: attempt.signal }).catch(() => {});
      if (attempt.signal.aborted) return;
      // Twice, because a reconnect breaks the open connections.
      if (!(await check(probePort)) && !(await check(probePort))) {
        if (!attempt.signal.aborted) fail(new DirectUnavailable("the worker stopped answering"));
        return;
      }
    }
  };
  let readyTimer: Timer | undefined;
  let derpmapUrl = "";
  let stderr: string | null = "";
  try {
    await runTailcat({
      api,
      workerId: worker.id,
      command: (address, mapUrl) => {
        derpmapUrl = mapUrl;
        readyTimer = setTimeout(() => fail(new DirectUnavailable(`the direct connection was not ready within ${timing.readyMs / 1000} s`)), timing.readyMs);
        return ["forward", `--bind=${LOOPBACK}`, address, `${localPort}:${remotePort}`, `0:${PROBE_PORT}`];
      },
      stdio: "ignore",
      signal: AbortSignal.any([signal, attempt.signal]),
      env,
      // tailcat prints a line for each port once it holds it, so these ports are not those of another program.
      onStderr: (text) => {
        if (stderr === null) return;
        stderr += text;
        const [port, probePort] = [...stderr.matchAll(/forwarding 127\.0\.0\.1:(\d+) /g)].map((match) => Number(match[1]));
        if (probePort === undefined) return;
        stderr = null;
        if (!acceptPort(port)) return fail(new PortRefused(`port ${port} is reserved`));
        void watch(port, probePort);
      },
    });
  } catch (error) {
    if (signal.aborted) return;
    throw failure ?? error;
  } finally {
    clearTimeout(readyTimer);
    attempt.abort();
  }
  if (!signal.aborted) throw failure ?? new DirectUnavailable("tailcat ended by itself");
}

/** The orchestrator refused access for a reason that waiting does not change. */
function refused(error: unknown): boolean {
  return error instanceof WhApiError && error.status < 500 && error.code !== "WORKER_OFFLINE" && error.status !== 408 && error.status !== 429;
}

/** Resolves when the worker answers through the forward. Rejects without leaving a tailcat process behind. */
export async function startForward(options: ForwardOptions): Promise<Forward> {
  const { worker, remotePort, signal } = options;
  if (!process.versions.bun) throw new DirectUnavailable("direct connections need an agent that runs on Bun");
  const timing = { ...TIMING, ...options.timing };
  const stopped = new AbortController();
  const ready = Promise.withResolvers<void>();
  const acceptPort = (port: number) => !(options.sameHost && port === remotePort) && (options.claimPort?.(port) ?? true);
  let localPort = (await portFree(remotePort)) && acceptPort(remotePort) ? remotePort : 0;
  let connected = false;
  let downSince: number | null = null;
  let downReason: string | null = null;

  const run = async () => {
    for (;;) {
      try {
        return await runOnce(options, timing, localPort, stopped.signal, acceptPort, (port) => {
          localPort = port;
          connected = true;
          downSince = downReason = null;
          ready.resolve();
        });
      } catch (error) {
        if (!connected) {
          // Another program took the port since the check above, or the system chose a port that is reserved.
          const retry = error instanceof PortRefused || (localPort !== 0 && /address already in use/.test(String(error)));
          if (!retry) throw error;
          localPort = 0;
          continue;
        }
        downSince ??= Date.now();
        downReason = errorText(error);
        if (refused(error) || Date.now() - downSince > timing.reconnectMs) throw error;
        await sleep(timing.retryMs, undefined, { signal: stopped.signal }).catch(() => {});
        if (stopped.signal.aborted) return;
      }
    }
  };

  signal?.throwIfAborted();
  const cancel = () => stopped.abort();
  signal?.addEventListener("abort", cancel, { once: true });
  const done = run();
  done.then(() => ready.reject(new Error("the forward was stopped")), ready.reject);
  try {
    await ready.promise;
  } catch (error) {
    signal?.throwIfAborted();
    throw error;
  } finally {
    signal?.removeEventListener("abort", cancel);
  }
  if (signal?.aborted) {
    stopped.abort();
    await done;
    signal.throwIfAborted();
  }
  return {
    worker,
    remotePort,
    localPort,
    url: `http://${LOOPBACK}:${localPort}`,
    get downReason() {
      return downReason;
    },
    done,
    stop: () => {
      stopped.abort();
      return done.catch(() => {});
    },
  };
}

/** Server codes that say the worker cannot give direct access. */
const NO_DIRECT_ACCESS = ["RELAY_NOT_CONFIGURED", "WORKER_IMAGE_OUTDATED", "LISTENER_FAILED"];

/** What to add to an error that means that no direct connection is possible; null for other errors. */
export function noDirectConnectionHint(error: unknown): string | null {
  const impossible = error instanceof DirectUnavailable || (error instanceof WhApiError && NO_DIRECT_ACCESS.includes(error.code));
  return impossible ? "Worker ports are reached only through a direct tailcat connection, there is no other path." : null;
}

export interface ForwardEntry {
  /** `local-<port>`. */
  id: string;
  name: string;
  forward: Forward;
  /** Why the connection is gone for good; null while it is open or reconnecting. */
  lost: string | null;
}

interface PendingStart {
  entry: Promise<ForwardEntry>;
  callers: number;
  /** Cancels the start when no caller waits any more. */
  cancel: AbortController;
}

/** The forwards of one agent session. A target is a port of a worker. */
class ForwardSession {
  private readonly entries = new Map<string, ForwardEntry>();
  private readonly pending = new Map<string, PendingStart>();
  /** Every forward whose tailcat may run, also those already removed from `entries`. */
  private readonly running = new Set<Forward>();
  /** The target of each local port that was given out or is being opened. Kept after a forward ended, because its URL may still be in use. */
  private readonly portTargets = new Map<number, string>();
  private readonly ended = new AbortController();

  constructor(
    private readonly api: WhApi,
    private readonly options: SessionForwardOptions,
  ) {}

  /** Returns the forward to the same port when there is one. Rejects when `signal` aborts, or with an AbortError when the session ends. */
  async add(worker: WorkerView, remotePort: number, name: string, signal?: AbortSignal): Promise<ForwardEntry> {
    signal?.throwIfAborted();
    this.ended.signal.throwIfAborted();
    const target = `${worker.id}:${remotePort}`;
    for (const entry of this.entries.values()) {
      if (entry.forward.worker.id !== worker.id || entry.forward.remotePort !== remotePort) continue;
      if (entry.lost === null) return entry;
      this.entries.delete(entry.id);
    }
    let start = this.pending.get(target);
    if (!start) {
      const cancel = new AbortController();
      start = { entry: this.start(worker, remotePort, name, target, cancel.signal), callers: 0, cancel };
      this.pending.set(target, start);
    }
    start.callers++;
    const cancelled = Promise.withResolvers<never>();
    const onAbort = () => cancelled.reject(signal?.reason);
    signal?.addEventListener("abort", onAbort, { once: true });
    try {
      return await Promise.race([start.entry, cancelled.promise]);
    } finally {
      signal?.removeEventListener("abort", onAbort);
      if (--start.callers === 0) {
        if (this.pending.get(target) === start) this.pending.delete(target);
        start.cancel.abort();
        await start.entry.catch(() => {});
      }
    }
  }

  private async start(worker: WorkerView, remotePort: number, name: string, target: string, cancelled: AbortSignal): Promise<ForwardEntry> {
    const { env, timing, localHash = null } = this.options;
    const claimed = new Set<number>();
    const claimPort = (port: number) => {
      const owner = this.portTargets.get(port);
      if (owner !== undefined) return owner === target;
      this.portTargets.set(port, target);
      claimed.add(port);
      return true;
    };
    let forward: Forward;
    let given: number | null = null;
    try {
      const signal = AbortSignal.any([cancelled, this.ended.signal]);
      forward = await startForward({ api: this.api, worker, remotePort, sameHost: isThisMachine(worker, localHash), claimPort, signal, env, timing });
      given = forward.localPort;
    } finally {
      // These ports were never given out.
      for (const port of claimed) if (port !== given) this.portTargets.delete(port);
    }
    this.running.add(forward);
    const entry: ForwardEntry = { id: `local-${forward.localPort}`, name, forward, lost: null };
    void forward.done.catch((error) => (entry.lost = errorText(error))).finally(() => this.running.delete(forward));
    if (this.ended.signal.aborted) {
      await forward.stop();
      this.ended.signal.throwIfAborted();
    }
    this.entries.set(entry.id, entry);
    return entry;
  }

  list(): ForwardEntry[] {
    return [...this.entries.values()];
  }

  /** False when this session has no such forward. */
  async remove(id: string): Promise<boolean> {
    const entry = this.entries.get(id);
    if (!entry) return false;
    this.entries.delete(id);
    await entry.forward.stop();
    return true;
  }

  /** Ends every tailcat process of the session, also of forwards that are starting or reconnecting. */
  async close(): Promise<void> {
    this.ended.abort();
    this.entries.clear();
    await Promise.allSettled([...[...this.pending.values()].map((start) => start.entry), ...[...this.running].map((forward) => forward.stop())]);
  }
}

export interface SessionForwardOptions extends Pick<ForwardOptions, "env" | "timing"> {
  /** Recognizes the worker on this machine, see machine.ts. */
  localHash?: string | null;
}

/** Holds the forwards of the current agent session, for hosts that change sessions within one process. */
export class SessionForwards {
  /** Read it before the first `await` of an action, so that the action stays with the session that called it. */
  current: ForwardSession;

  constructor(
    private readonly api: WhApi,
    private readonly options: SessionForwardOptions = {},
  ) {
    this.current = new ForwardSession(api, options);
  }

  /** Ends the forwards of the current session and begins the next one. */
  close(): Promise<void> {
    const previous = this.current;
    this.current = new ForwardSession(this.api, this.options);
    return previous.close();
  }
}
