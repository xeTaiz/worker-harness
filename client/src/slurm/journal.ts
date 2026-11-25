import { createHash, randomUUID } from "node:crypto";
import { mkdir, open, readdir, readFile, rename, rm } from "node:fs/promises";
import { homedir } from "node:os";
import { join } from "node:path";
import type { LeaseState } from "../types.ts";
import type { ClusterProfile, Environment } from "./profiles.ts";
import type { RequestedResources } from "./resources.ts";
import type { ClusterSubmitRequest } from "./lease.ts";

/**
 * Durable local record of one Slurm lease submission. The lease token is kept so a
 * replayed request reuses the same token hash; it never leaves this machine except
 * through the staged run directory.
 */
export interface SubmissionJournal {
  version: 1;
  request_id: string;
  token: string;
  created_at: number;
  profile: ClusterProfile;
  request: ClusterSubmitRequest;
  resources?: RequestedResources;
  lease_id?: string;
  worker_id?: string;
  initial_job_id?: string;
  run_dir?: string;
  staged?: boolean;
  /** Set before sbatch runs: from here on only recovery may learn the scheduler id. */
  submission_attempted?: boolean;
  scheduler_job_id?: string;
  /** Last state successfully PATCHed to the orchestrator. */
  reported_state?: LeaseState;
  terminal?: boolean;
}

const REQUEST_ID = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

export function validRequestId(value: string): boolean {
  return REQUEST_ID.test(value);
}

/** `${XDG_STATE_HOME:-~/.local/state}/worker-harness/slurm/<sha256(orchestrator)>`: never mixes orchestrators. */
export function journalDirectory(env: Environment, orchestratorUrl: string): string {
  const base = env.XDG_STATE_HOME?.trim() || join(env.HOME || homedir(), ".local", "state");
  return join(base, "worker-harness", "slurm", createHash("sha256").update(orchestratorUrl).digest("hex"));
}

export class JournalStore {
  constructor(readonly directory: string) {}

  private path(requestId: string): string {
    if (!validRequestId(requestId)) throw new Error(`invalid request_id ${JSON.stringify(requestId)}`);
    return join(this.directory, `${requestId}.json`);
  }

  async load(requestId: string): Promise<SubmissionJournal | undefined> {
    try {
      return JSON.parse(await readFile(this.path(requestId), "utf8")) as SubmissionJournal;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
      throw error;
    }
  }

  /** Atomic, fsynced replace: a crash leaves either the old or the new record. */
  async save(journal: SubmissionJournal): Promise<void> {
    await mkdir(this.directory, { recursive: true, mode: 0o700 });
    const path = this.path(journal.request_id);
    const temporary = `${path}.${randomUUID()}.tmp`;
    try {
      const file = await open(temporary, "wx", 0o600);
      try {
        await file.writeFile(JSON.stringify(journal));
        await file.sync();
      } finally {
        await file.close();
      }
      await rename(temporary, path);
    } finally {
      await rm(temporary, { force: true });
    }
  }

  async active(): Promise<SubmissionJournal[]> {
    let names: string[];
    try {
      names = await readdir(this.directory);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return [];
      throw error;
    }
    const journals = await Promise.all(names.filter((name) => name.endsWith(".json")).map((name) => this.load(name.slice(0, -5))));
    return journals.filter((journal): journal is SubmissionJournal => !!journal && !journal.terminal && !!journal.submission_attempted);
  }
}
