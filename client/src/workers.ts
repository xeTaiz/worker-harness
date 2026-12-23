/** Resolves the worker references people and agents type: ID, display name or hostname. */
import type { WhApi } from "./api.ts";
import type { WorkerView } from "./types.ts";

function candidates(workers: WorkerView[]): string {
  return workers.map((worker) => `${worker.name} (host=${worker.hostname}, id=${worker.id}, ${worker.status})`).join("; ");
}

/** Case-insensitive; an ID match wins over names. Throws with the candidates when `ref` is unknown or ambiguous. */
export async function resolveWorker(api: Pick<WhApi, "listWorkers">, ref: string): Promise<WorkerView> {
  const workers = await api.listWorkers();
  const wanted = ref.trim().toLowerCase();
  const byId = workers.find((worker) => worker.id.toLowerCase() === wanted);
  if (byId) return byId;
  const matches = workers.filter((worker) => worker.name.toLowerCase() === wanted || worker.hostname.toLowerCase() === wanted);
  if (matches.length === 1) return matches[0];
  if (matches.length > 1) throw new Error(`Worker ${JSON.stringify(ref)} is ambiguous; use the ID of one of: ${candidates(matches)}`);
  throw new Error(`Unknown worker ${JSON.stringify(ref)}; ${workers.length ? `visible workers: ${candidates(workers)}` : "no workers are visible to you"}`);
}
