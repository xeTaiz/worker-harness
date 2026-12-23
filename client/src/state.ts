/**
 * Per-session client state in `${XDG_STATE_HOME:-~/.local/state}/worker-harness/sessions/`.
 * A session's event `recipient` is a random id persisted under a hash of the
 * host's session key, together with the last consumed event sequence.
 */
import { createHash, randomUUID } from "node:crypto";
import { closeSync, mkdirSync, openSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import type { Env } from "./config.ts";
import { tryFlock } from "./flock.ts";
import { field } from "./json.ts";
import type { WhEvent } from "./types.ts";

/** Changes take well under a millisecond; this long only if a process was suspended in the middle of one. */
const LOCK_WAIT_MS = 5000;

/** An open `notify` of a `run`: the first log line that matches is delivered once. */
export interface LogWatch {
  job_id: string;
  pattern: string;
}

/** The end of a job, handed to the host as the result of a background job, which the agent may not have seen yet. */
export interface HandedResult {
  job_id: string;
  /** ID of the host's background job. */
  host_job_id: string;
  /** Unix milliseconds of the hand-over; the host reuses its job IDs. */
  since: number;
  /** The final event, once it has arrived. It is delivered unless the transcript shows the result. */
  event?: WhEvent;
}

export interface SessionState {
  recipient: string;
  /** Last consumed event sequence. */
  after: number;
  /** Unix seconds when the recipient was created; older events are consumed silently. */
  since: number;
  /** Open log watches; they resume after a restart. */
  watches: LogWatch[];
  /** Newest results whose arrival in the transcript is not confirmed. */
  results: HandedResult[];
}

function isWatches(value: unknown): value is LogWatch[] {
  return Array.isArray(value) && value.every((item) => typeof field(item, "job_id") === "string" && typeof field(item, "pattern") === "string");
}

function isResults(value: unknown): value is HandedResult[] {
  return (
    Array.isArray(value) &&
    value.every((item) => typeof field(item, "job_id") === "string" && typeof field(item, "host_job_id") === "string" && typeof field(item, "since") === "number")
  );
}

export function stateDir(env: Env): string {
  const base = env.XDG_STATE_HOME?.trim() || join(env.HOME || homedir(), ".local", "state");
  return join(base, "worker-harness");
}

/** The state of one session. Processes with the same session key share the file, for example all Claude Code sessions of a machine. */
export class SessionStore {
  readonly path: string;

  constructor(sessionKey: string, env: Env = process.env) {
    const digest = createHash("sha256").update(sessionKey).digest("hex").slice(0, 32);
    this.path = join(stateDir(env), "sessions", `${digest}.json`);
  }

  /** Loads the session's state, creating a fresh recipient on first use. */
  load(): SessionState {
    // A save replaces the file in one step, so reading needs no lock and works when nothing can be written.
    return this.read() ?? this.locked(() => this.readOrCreate());
  }

  /** Changes only the returned fields of the stored state. No other process can change it in between. */
  update(change: (state: SessionState) => Partial<SessionState>): void {
    this.locked(() => {
      const state = this.readOrCreate();
      this.save({ ...state, ...change(state) });
    });
  }

  /** Lets one relay at a time follow a watch. Returns the release, or null while another one follows it. */
  lockWatch(watch: LogWatch): (() => void) | null {
    const digest = createHash("sha256").update(JSON.stringify([watch.job_id, watch.pattern])).digest("hex").slice(0, 16);
    const path = `${this.path}.${digest}.lock`;
    let fd: number | null = openSync(path, "a", 0o600);
    if (tryFlock(fd) === false) {
      closeSync(fd);
      return null;
    }
    return () => {
      if (fd === null) return;
      rmSync(path, { force: true });
      closeSync(fd);
      fd = null;
    };
  }

  private locked<T>(work: () => T): T {
    mkdirSync(join(this.path, ".."), { recursive: true, mode: 0o700 });
    // Not the state file itself: every save replaces that one.
    const fd = openSync(`${this.path}.lock`, "a", 0o600);
    try {
      const pause = new Int32Array(new SharedArrayBuffer(4));
      const deadline = performance.now() + LOCK_WAIT_MS;
      while (tryFlock(fd) === false) {
        if (performance.now() > deadline) throw new Error(`Worker Harness session state ${this.path} is locked by another process`);
        Atomics.wait(pause, 0, 0, 1);
      }
      return work();
    } finally {
      closeSync(fd);
    }
  }

  /** Only under the lock, so that all processes get the same recipient. */
  private readOrCreate(): SessionState {
    const stored = this.read();
    if (stored) return stored;
    const fresh: SessionState = { recipient: randomUUID(), after: 0, since: Date.now() / 1000, watches: [], results: [] };
    this.save(fresh);
    return fresh;
  }

  private read(): SessionState | null {
    let raw: string;
    try {
      raw = readFileSync(this.path, "utf8");
    } catch (error) {
      if (field(error, "code") !== "ENOENT") throw error;
      return null;
    }
    const parsed: unknown = JSON.parse(raw);
    const recipient = field(parsed, "recipient");
    const after = field(parsed, "after");
    const since = field(parsed, "since");
    // Both are missing in files of older versions.
    const watches = field(parsed, "watches") ?? [];
    const results = field(parsed, "results") ?? [];
    if (
      typeof recipient !== "string" || !recipient || !Number.isSafeInteger(after) || typeof after !== "number" || after < 0 ||
      typeof since !== "number" || !isWatches(watches) || !isResults(results)
    ) {
      throw new Error(`Corrupt Worker Harness session state ${this.path}; delete it to start a new recipient.`);
    }
    return { recipient, after, since, watches, results };
  }

  /** Atomic replace so a crash never leaves a torn file. */
  private save(state: SessionState): void {
    const temporary = `${this.path}.${randomUUID()}.tmp`;
    writeFileSync(temporary, JSON.stringify(state), { mode: 0o600 });
    renameSync(temporary, this.path);
  }
}
