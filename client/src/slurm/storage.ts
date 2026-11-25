import { randomBytes, randomUUID } from "node:crypto";
import { posix } from "node:path";
import type { JobCreate, JobView, WorkerView } from "../types.ts";
import type { StorageMapping } from "./profiles.ts";
import { py, shellQuote, SlurmClientError, type SlurmTransport, type SshConnection } from "./ssh.ts";

export type MarkerStatus = "match" | "mismatch" | "missing_marker" | "not_on_personal_worker";
export interface MarkerCheck {
  storage_id: string;
  shared_root: string;
  status: MarkerStatus;
  /** First line of `<shared_root>/.wh-storage` on the login node, when present. */
  login_marker: string | null;
  /** Personal worker whose report includes this storage, when one is online. */
  worker?: { id: string; name: string; path: string };
}

export type StorageApi = {
  listWorkers(): Promise<WorkerView[]>;
  createJob(body: JobCreate): Promise<JobView>;
  getJob(id: string): Promise<JobView>;
};

const MARKER_READ = String.raw`
# wh:storage-markers
import json,os,sys
out={}
for root in json.load(sys.stdin):
 path=os.path.join(root,'.wh-storage')
 try:
  with open(path) as f: first=f.readline(4096).strip()
  out[root]=first or None
 except (FileNotFoundError,NotADirectoryError): out[root]=None
print(json.dumps(out))
`;

/** Read `.wh-storage` at each mapped root on the login node (missing marker → null). */
export async function readLoginMarkers(transport: SlurmTransport, connection: SshConnection, roots: string[], signal?: AbortSignal): Promise<Record<string, string | null>> {
  const raw = JSON.parse(await transport(connection, py(MARKER_READ), JSON.stringify(roots), { timeout_ms: 30_000, max_bytes: 64 * 1024, signal }));
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) throw new SlurmClientError("MARKER_READ_FAILED", "login node returned an invalid marker report");
  return raw as Record<string, string | null>;
}

/** Online personal workers of the caller (the server shows `personal` only to its owner). */
function personalWorkers(workers: WorkerView[]): WorkerView[] {
  return workers.filter((worker) => worker.kind === "personal" && worker.status !== "offline");
}

/** Pure comparison of login-node markers with the storage IDs the user's personal worker reports. */
export function compareMarkers(mappings: Pick<StorageMapping, "storage_id" | "shared_root">[], markers: Record<string, string | null>, workers: WorkerView[]): MarkerCheck[] {
  const personal = personalWorkers(workers);
  return mappings.map((mapping) => {
    const login = markers[mapping.shared_root] ?? null;
    const owner = personal.find((worker) => worker.storages.some((storage) => storage.storage_id === mapping.storage_id));
    const reported = owner?.storages.find((storage) => storage.storage_id === mapping.storage_id);
    const worker = owner && reported ? { id: owner.id, name: owner.name, path: reported.path } : undefined;
    const status: MarkerStatus = login === null ? "missing_marker" : login !== mapping.storage_id ? "mismatch" : worker ? "match" : "not_on_personal_worker";
    return { storage_id: mapping.storage_id, shared_root: mapping.shared_root, status, login_marker: login, ...(worker ? { worker } : {}) };
  });
}

export function describeMarkerCheck(check: MarkerCheck): string {
  switch (check.status) {
    case "match": return `${check.shared_root}: marker ${check.storage_id} matches personal worker ${check.worker!.name} (${check.worker!.path})`;
    case "mismatch": return `${check.shared_root}: login-node marker ${check.login_marker} differs from expected storage ${check.storage_id}`;
    case "missing_marker": return `${check.shared_root}: no readable .wh-storage marker on the login node`;
    case "not_on_personal_worker": return `${check.shared_root}: marker matches ${check.storage_id}, but no online personal worker reports this storage`;
  }
}

export interface MarkerVerificationOptions { api: Pick<StorageApi, "listWorkers">; transport: SlurmTransport; signal?: AbortSignal }

/** Throws unless every mapping's login-node marker matches a storage the personal worker reports. */
export async function verifyStorageMarkers(connection: SshConnection, mappings: Pick<StorageMapping, "storage_id" | "shared_root">[], options: MarkerVerificationOptions): Promise<MarkerCheck[]> {
  if (!mappings.length) throw new SlurmClientError("STORAGE_NOT_VERIFIED", "at least one storage mapping is required");
  const [markers, workers] = await Promise.all([
    readLoginMarkers(options.transport, connection, mappings.map((mapping) => mapping.shared_root), options.signal),
    options.api.listWorkers(),
  ]);
  const checks = compareMarkers(mappings, markers, workers);
  const failed = checks.filter((check) => check.status !== "match");
  if (failed.length) throw new SlurmClientError("STORAGE_NOT_VERIFIED", failed.map(describeMarkerCheck).join("; "), checks);
  return checks;
}

const PROBE_READ = String.raw`
# wh:probe-read
import os,sys,time
root=os.path.realpath(sys.argv[1]); probe=os.path.join(root,sys.argv[2])
# A completed worker write can still sit in a writeback cache: retry absence only.
deadline=time.monotonic()+30
while not os.path.lexists(probe):
 remaining=deadline-time.monotonic()
 if remaining<=0: raise SystemExit('probe not visible on the login node after 30 seconds')
 time.sleep(min(0.25,remaining))
if os.path.commonpath([root,os.path.realpath(probe)])!=root: raise SystemExit('probe escapes the storage root')
with open(probe) as f: sys.stdout.write(f.read(1024))
`;

const TERMINAL_JOB: Readonly<Record<string, true>> = { finished: true, failed: true, stopped: true, lost: true };

export interface WriteProbeOptions {
  api: StorageApi;
  transport: SlurmTransport;
  signal?: AbortSignal;
  /** Job polling interval; tests shorten it. */
  poll_ms?: number;
  timeout_ms?: number;
}

/**
 * Write a random payload into `<worker path>/.wh-probe-<uuid>` with a CPU job on the
 * user's personal worker, then read it back on the login node. Probes stay in place.
 */
export async function writeProbe(connection: SshConnection, check: MarkerCheck, options: WriteProbeOptions): Promise<void> {
  if (check.status !== "match" || !check.worker) throw new SlurmClientError("STORAGE_NOT_VERIFIED", describeMarkerCheck(check));
  const probe = `.wh-probe-${randomUUID()}`;
  const payload = randomBytes(32).toString("hex");
  let job = await options.api.createJob({
    worker_id: check.worker.id,
    name: "wh storage write probe",
    command: `umask 077; printf '%s' ${shellQuote(payload)} > ${shellQuote(posix.join(check.worker.path, probe))}`,
    gpu_count: 0,
  });
  const deadline = Date.now() + (options.timeout_ms ?? 60_000);
  while (!TERMINAL_JOB[job.state]) {
    options.signal?.throwIfAborted();
    if (Date.now() > deadline) throw new SlurmClientError("STORAGE_PROBE_TIMEOUT", `probe job ${job.id} did not finish on ${check.worker.name}`);
    await Bun.sleep(options.poll_ms ?? 500);
    job = await options.api.getJob(job.id);
  }
  if (job.state !== "finished" || job.exit_code !== 0) throw new SlurmClientError("STORAGE_PROBE_FAILED", `probe job ${job.id} ended ${job.state} (exit ${job.exit_code ?? "unknown"}) on ${check.worker.name}`);
  const seen = await options.transport(connection, py(PROBE_READ, [check.shared_root, probe]), undefined, { timeout_ms: 45_000, max_bytes: 1024, signal: options.signal });
  if (seen !== payload) throw new SlurmClientError("STORAGE_NOT_VERIFIED", `${check.shared_root}: login node read different contents for ${probe}; this is not the same filesystem`);
}

/** Setup gate: every mapping's marker matches the personal worker, then a write probe per mapping. */
export async function verifyStorageMappings(connection: SshConnection, mappings: Pick<StorageMapping, "storage_id" | "shared_root">[], options: WriteProbeOptions): Promise<MarkerCheck[]> {
  const checks = await verifyStorageMarkers(connection, mappings, options);
  for (const check of checks) await writeProbe(connection, check, options);
  return checks;
}
