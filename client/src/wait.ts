/** Waits for the end of a job by reading it regularly, so no event stream is needed. */
import { requestSignal, type WhApi } from "./api.ts";
import { isPermanent, sleep } from "./sse.ts";
import { time } from "./tools/format.ts";
import { TERMINAL_JOB_STATES, type JobView } from "./types.ts";

/** Log lines shown with the end of a job. */
export const END_LOG_LINES = 20;
const POLL_MS = 10_000;
const LOG_ATTEMPTS = 3;
const LOG_RETRY_MS = 1000;

export interface JobEnd {
  job: JobView;
  /** Last log lines; null when the log could not be read. */
  lines: string[] | null;
}

export interface WaitOptions {
  /** Called once when the worker goes offline or the job cannot be read, and once when that is over. */
  onStatus?: (text: string) => Promise<void> | void;
  /** Its abort tells that the job has ended: the wait reads it at once instead of after `pollMs`. */
  ended?: AbortSignal;
  pollMs?: number;
}

async function lastLines(api: WhApi, jobId: string, signal: AbortSignal): Promise<string[] | null> {
  for (let attempt = 1; ; attempt++) {
    try {
      return (await api.getJobLogs(jobId, { tail: END_LOG_LINES }, requestSignal(signal))).lines;
    } catch (error) {
      signal.throwIfAborted();
      // The job has ended: its result must not wait for a log that stays unreadable.
      if (isPermanent(error) || attempt === LOG_ATTEMPTS) return null;
    }
    await sleep(LOG_RETRY_MS, signal);
    signal.throwIfAborted();
  }
}

/**
 * Resolves when the job has ended, however long that takes. Network and server
 * errors are retried; rejects when `signal` aborts and on errors that no retry
 * can fix (bad key, no access, unknown job).
 */
export async function waitForJob(api: WhApi, jobId: string, signal: AbortSignal, options: WaitOptions = {}): Promise<JobEnd> {
  const { onStatus, pollMs = POLL_MS } = options;
  let ended = options.ended;
  let id = jobId;
  let offlineSince: number | null = null;
  let unreadable = false;
  for (;;) {
    signal.throwIfAborted();
    // Only one early read: later ones after an error keep the normal pace.
    if (ended?.aborted) ended = undefined;
    try {
      const job = await api.getJob(id, requestSignal(signal));
      // A prefix can become ambiguous while the job runs.
      id = job.id;
      if (TERMINAL_JOB_STATES[job.state]) return { job, lines: await lastLines(api, id, signal) };
      if (unreadable) await onStatus?.("the job can be read again");
      unreadable = false;
      const since = job.worker_offline_since ?? null;
      if (since !== offlineSince) await onStatus?.(since === null ? "worker online again" : `worker offline since ${time(since)}`);
      offlineSince = since;
    } catch (error) {
      signal.throwIfAborted();
      if (isPermanent(error)) throw error;
      if (!unreadable) await onStatus?.(`cannot read the job, retrying: ${error instanceof Error ? error.message : String(error)}`);
      unreadable = true;
    }
    await sleep(pollMs, ended ? AbortSignal.any([signal, ended]) : signal);
  }
}
