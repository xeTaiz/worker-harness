/** Resolves the worker references people and agents type: ID, display name or hostname. */
import type { WhApi } from "./api.ts";
import type { WorkerView } from "./types.ts";

function candidates(workers: WorkerView[]): string {
  return workers.map((worker) => `${worker.name} (host=${worker.hostname}, id=${worker.id}, ${worker.status})`).join("; ");
}

/** Workers whose ID, name or hostname is `ref`, without regard to case; an ID match wins over names. */
export function matchWorkers(workers: WorkerView[], ref: string): WorkerView[] {
  const wanted = ref.trim().toLowerCase();
  const byId = workers.filter((worker) => worker.id.toLowerCase() === wanted);
  return byId.length ? byId : workers.filter((worker) => worker.name.toLowerCase() === wanted || worker.hostname.toLowerCase() === wanted);
}

/** Throws with the candidates when `ref` is unknown or ambiguous. */
export async function resolveWorker(api: Pick<WhApi, "listWorkers">, ref: string): Promise<WorkerView> {
  const workers = await api.listWorkers();
  const matches = matchWorkers(workers, ref);
  if (matches.length === 1) return matches[0];
  if (matches.length > 1) throw new Error(`Worker ${JSON.stringify(ref)} is ambiguous; use the ID of one of: ${candidates(matches)}`);
  throw new Error(`Unknown worker ${JSON.stringify(ref)}; ${workers.length ? `visible workers: ${candidates(workers)}` : "no workers are visible to you"}`);
}
