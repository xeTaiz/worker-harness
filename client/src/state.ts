/**
 * Per-session client state in `${XDG_STATE_HOME:-~/.local/state}/worker-harness/sessions/`.
 * A session's event `recipient` is a random id persisted under a hash of the
 * host's session key, together with the last consumed event sequence.
 */
import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import type { Env } from "./config.ts";
import { field } from "./json.ts";

export interface SessionState {
  recipient: string;
  /** Last consumed event sequence. */
  after: number;
  /** Unix seconds when the recipient was created; older events are consumed silently. */
  since: number;
}

export function stateDir(env: Env): string {
  const base = env.XDG_STATE_HOME?.trim() || join(env.HOME || homedir(), ".local", "state");
  return join(base, "worker-harness");
}

export class SessionStore {
  readonly path: string;

  constructor(sessionKey: string, env: Env = process.env) {
    const digest = createHash("sha256").update(sessionKey).digest("hex").slice(0, 32);
    this.path = join(stateDir(env), "sessions", `${digest}.json`);
  }

  /** Loads the session's state, creating a fresh recipient on first use. */
  load(now = Date.now() / 1000): SessionState {
    let raw: string;
    try {
      raw = readFileSync(this.path, "utf8");
    } catch (error) {
      if (field(error, "code") !== "ENOENT") throw error;
      const fresh = { recipient: randomUUID(), after: 0, since: now };
      this.save(fresh);
      return fresh;
    }
    const parsed: unknown = JSON.parse(raw);
    const recipient = field(parsed, "recipient");
    const after = field(parsed, "after");
    const since = field(parsed, "since");
    if (typeof recipient !== "string" || !recipient || !Number.isSafeInteger(after) || typeof after !== "number" || after < 0 || typeof since !== "number") {
      throw new Error(`Corrupt Worker Harness session state ${this.path}; delete it to start a new recipient.`);
    }
    return { recipient, after, since };
  }

  /** Atomic replace so a crash never leaves a torn file. */
  save(state: SessionState): void {
    mkdirSync(join(this.path, ".."), { recursive: true, mode: 0o700 });
    const temporary = `${this.path}.${randomUUID()}.tmp`;
    writeFileSync(temporary, JSON.stringify(state), { mode: 0o600 });
    renameSync(temporary, this.path);
  }
}
