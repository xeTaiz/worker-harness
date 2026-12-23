/** Finds results of host background jobs in the OMP transcript. */
import { field } from "../json.ts";
import type { HandedResult } from "../state.ts";
import { shortId } from "../tools/format.ts";
import type { HostContext } from "./host.ts";

/** Label of the background job that waits for a job. The host cuts labels at 120 characters. */
export function trackingLabel(name: string, jobId: string): string {
  return `${name.slice(0, 80)} (${shortId(jobId)})`;
}

/** The settled background jobs that a transcript entry shows to the agent. */
function settledJobs(entry: unknown): { id: unknown; label: unknown }[] {
  const rows = (details: unknown): unknown[] => {
    const jobs = field(details, "jobs");
    return Array.isArray(jobs) ? jobs : [];
  };
  // OMP delivers a result by itself as an `async-result` message ...
  if (field(entry, "type") === "custom_message" && field(entry, "customType") === "async-result") {
    return rows(field(entry, "details")).map((job) => ({ id: field(job, "jobId"), label: field(job, "label") }));
  }
  // ... or as part of the answer of the `wait` tool, which lists running jobs too.
  const message = field(entry, "message");
  if (field(message, "role") !== "toolResult" || field(message, "toolName") !== "wait") return [];
  return rows(field(message, "details"))
    .filter((job) => ["completed", "failed"].includes(String(field(job, "status"))))
    .map((job) => ({ id: field(job, "id"), label: field(job, "label") }));
}

/** Whether the agent has the result. False when in doubt, for example in a branch that does not contain it. */
export function showsResult(ctx: HostContext, result: HandedResult): boolean {
  const entries = ctx.sessionManager.getBranch?.() ?? [];
  const suffix = `(${shortId(result.job_id)})`;
  for (let i = entries.length - 1; i >= 0; i--) {
    const at = Date.parse(String(field(entries[i], "timestamp")));
    if (at < result.since) {
      // The host adds queued messages later, but with their original time.
      if (field(entries[i], "type") === "custom_message") continue;
      return false;
    }
    if (Number.isNaN(at)) continue;
    if (settledJobs(entries[i]).some(({ id, label }) => id === result.host_job_id && String(label).endsWith(suffix))) return true;
  }
  return false;
}
