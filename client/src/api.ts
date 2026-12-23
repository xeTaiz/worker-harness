/**
 * The one control-API client shared by the OMP extension, the MCP server and
 * the Slurm client. Credentials are resolved per request (see config.ts).
 */
import { resolveConnection, type Connection } from "./config.ts";
import { field } from "./json.ts";
import type {
  JobCreate,
  JobLogs,
  JobState,
  JobUpdate,
  JobView,
  LeaseCreate,
  LeaseGrant,
  LeaseObservation,
  LeaseView,
  NotebookCreate,
  NotebookView,
  QueueBoard,
  QueuePreview,
  SshAccess,
  StorageView,
  TunnelCreate,
  TunnelTicket,
  TunnelView,
  UsageReport,
  WorkerView,
} from "./types.ts";

const API_PREFIX = "/api/v1";

/** Longer than the 20 s in which a worker starts a listener. */
const REQUEST_TIMEOUT_MS = 60_000;

/** Aborts one API request with `signal` or when the orchestrator does not answer. */
export function requestSignal(signal?: AbortSignal): AbortSignal {
  const timeout = AbortSignal.timeout(REQUEST_TIMEOUT_MS);
  return signal ? AbortSignal.any([signal, timeout]) : timeout;
}

/** A non-2xx response. `code` comes from `{detail: {code, message}}`, or is synthesized. */
export class WhApiError extends Error {
  override name = "WhApiError";
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
  }
}

/** Maps an error response body to a structured error; never throws itself. */
export async function errorFromResponse(response: Response): Promise<WhApiError> {
  const text = await response.text().catch(() => "");
  let body: unknown;
  try {
    body = JSON.parse(text);
  } catch {
    body = undefined;
  }
  const detail = field(body, "detail");
  const code = field(detail, "code");
  const message = field(detail, "message");
  if (typeof code === "string" && typeof message === "string") {
    return new WhApiError(response.status, code, message);
  }
  if (response.status === 422 && Array.isArray(detail)) {
    const problems = detail.map((item) => {
      const loc = field(item, "loc");
      const msg = String(field(item, "msg"));
      const where = Array.isArray(loc) ? loc.filter((part) => part !== "body").join(".") : "";
      return where ? `${where}: ${msg}` : msg;
    });
    return new WhApiError(422, "VALIDATION_ERROR", `Invalid request: ${problems.join("; ")}`);
  }
  const snippet = text.trim().slice(0, 300);
  return new WhApiError(
    response.status,
    `HTTP_${response.status}`,
    `HTTP ${response.status} ${response.statusText}${snippet ? `: ${snippet}` : ""}`,
  );
}

export interface WhApiOptions {
  /** Defaults to per-request resolution from the environment and config files. */
  connection?: () => Connection;
  fetch?: FetchFn;
}

type Query = Record<string, string | number | boolean | undefined>;

export type FetchFn = (input: string, init: RequestInit) => Promise<Response>;

export interface RawRequest {
  method?: string;
  query?: Query;
  headers?: Record<string, string>;
  body?: string;
  signal?: AbortSignal;
}

export class WhApi {
  private readonly connection: () => Connection;
  private readonly fetchImpl: FetchFn;

  constructor(options: WhApiOptions = {}) {
    this.connection = options.connection ?? (() => resolveConnection());
    this.fetchImpl = options.fetch ?? fetch;
  }

  /** Resolved lazily; throws the actionable ConfigError when unconfigured. */
  get baseUrl(): string {
    return this.connection().baseUrl;
  }

  /** Absolute URL plus auth headers, for callers that stream (sse.ts). */
  prepare(path: string, query: Query = {}): { url: string; headers: Record<string, string> } {
    const { baseUrl, apiKey } = this.connection();
    const url = new URL(`${baseUrl}${API_PREFIX}${path}`);
    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined) url.searchParams.set(key, String(value));
    }
    return { url: url.toString(), headers: { Authorization: `Bearer ${apiKey}` } };
  }

  async fetchRaw(path: string, init: RawRequest = {}): Promise<Response> {
    const prepared = this.prepare(path, init.query);
    const response = await this.fetchImpl(prepared.url, {
      method: init.method,
      body: init.body,
      signal: init.signal,
      headers: { ...prepared.headers, ...init.headers },
    });
    if (!response.ok) throw await errorFromResponse(response);
    return response;
  }

  async request<T>(method: string, path: string, options: { body?: unknown; query?: Query; signal?: AbortSignal } = {}): Promise<T> {
    const response = await this.fetchRaw(path, {
      method,
      query: options.query,
      signal: options.signal,
      headers: options.body === undefined ? { Accept: "application/json" } : { Accept: "application/json", "Content-Type": "application/json" },
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
    });
    if (response.status === 204) return undefined as T;
    // Unchecked by design: the server is the contract authority (CONTRACTS §4); DTOs are not re-validated client-side.
    const payload = (await response.json()) as T;
    return payload;
  }

  listWorkers(signal?: AbortSignal): Promise<WorkerView[]> {
    return this.request("GET", "/workers", { signal });
  }
  getWorker(id: string): Promise<WorkerView> {
    return this.request("GET", `/workers/${encodeURIComponent(id)}`);
  }
  /** Starts or reuses the worker's SSH listener for this tailcat client key (`nodekey:<hex>`). */
  openSshAccess(workerId: string, clientKey: string, signal?: AbortSignal): Promise<SshAccess> {
    return this.request("POST", `/workers/${encodeURIComponent(workerId)}/ssh`, { body: { client_key: clientKey }, signal });
  }
  setWorkerPool(workerId: string, enabled: boolean): Promise<WorkerView> {
    return this.request("PATCH", `/workers/${encodeURIComponent(workerId)}/pool`, { body: { enabled } });
  }

  listStorages(): Promise<StorageView[]> {
    return this.request("GET", "/storages");
  }

  createJob(body: JobCreate): Promise<JobView> {
    return this.request("POST", "/jobs", { body });
  }
  listJobs(filter: { worker_id?: string; state?: JobState; limit?: number } = {}): Promise<JobView[]> {
    return this.request("GET", "/jobs", { query: filter });
  }
  getJob(id: string, signal?: AbortSignal): Promise<JobView> {
    return this.request("GET", `/jobs/${encodeURIComponent(id)}`, { signal });
  }
  updateJob(id: string, body: JobUpdate): Promise<JobView> {
    return this.request("PATCH", `/jobs/${encodeURIComponent(id)}`, { body });
  }
  stopJob(id: string, reason?: string): Promise<JobView> {
    return this.request("POST", `/jobs/${encodeURIComponent(id)}/stop`, { body: reason === undefined ? {} : { reason } });
  }
  /** `tail` and `after` exclude each other. */
  getJobLogs(id: string, range: { tail?: number; after?: number } = {}, signal?: AbortSignal): Promise<JobLogs> {
    return this.request("GET", `/jobs/${encodeURIComponent(id)}/logs`, { query: range, signal });
  }

  getQueue(workerId: string): Promise<QueueBoard> {
    return this.request("GET", `/workers/${encodeURIComponent(workerId)}/queue`);
  }
  previewQueueMove(workerId: string, body: { job_id: string; to_position: number }): Promise<QueuePreview> {
    return this.request("POST", `/workers/${encodeURIComponent(workerId)}/queue/preview`, { body });
  }
  commitQueueMove(workerId: string, previewId: string): Promise<QueueBoard> {
    return this.request("POST", `/workers/${encodeURIComponent(workerId)}/queue/commit`, { body: { preview_id: previewId } });
  }
  getUsage(): Promise<UsageReport> {
    return this.request("GET", "/usage");
  }

  createLease(body: LeaseCreate): Promise<LeaseGrant> {
    return this.request("POST", "/leases", { body });
  }
  listLeases(): Promise<LeaseView[]> {
    return this.request("GET", "/leases");
  }
  getLease(id: string): Promise<LeaseView> {
    return this.request("GET", `/leases/${encodeURIComponent(id)}`);
  }
  patchLease(id: string, observation: LeaseObservation): Promise<LeaseView> {
    return this.request("PATCH", `/leases/${encodeURIComponent(id)}`, { body: observation });
  }

  createTunnel(body: TunnelCreate): Promise<TunnelView> {
    return this.request("POST", "/tunnels", { body });
  }
  listTunnels(): Promise<TunnelView[]> {
    return this.request("GET", "/tunnels");
  }
  deleteTunnel(id: string): Promise<void> {
    return this.request("DELETE", `/tunnels/${encodeURIComponent(id)}`);
  }
  createTunnelTicket(id: string): Promise<TunnelTicket> {
    return this.request("POST", `/tunnels/${encodeURIComponent(id)}/ticket`);
  }

  createNotebook(body: NotebookCreate): Promise<NotebookView> {
    return this.request("POST", "/notebooks", { body });
  }
  listNotebooks(): Promise<NotebookView[]> {
    return this.request("GET", "/notebooks");
  }
  deleteNotebook(id: string): Promise<void> {
    return this.request("DELETE", `/notebooks/${encodeURIComponent(id)}`);
  }
}
