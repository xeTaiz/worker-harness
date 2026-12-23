/**
 * Server-sent-event consumption for `/events` and `/jobs/{id}/logs/stream`.
 * Each frame is handed to the consumer and awaited before the cursor
 * advances, so a reconnect resumes exactly after the last consumed frame.
 */
import { WhApiError, type WhApi } from "./api.ts";
import { ConfigError } from "./config.ts";
import type { WhEvent } from "./types.ts";

export interface SseFrame {
  id?: string;
  event: string;
  data: string;
}

const MAX_LINE = 1 << 20;

/** Parses an SSE body; resolves at end of stream. Comments (keepalives) are skipped, lines over 1 MiB are shortened. */
export async function readSse(body: ReadableStream<Uint8Array>, onFrame: (frame: SseFrame) => Promise<void> | void): Promise<void> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let id: string | undefined;
  let event = "";
  let data: string[] = [];
  // Inside a line that is too long: the rest is dropped, so that the frame and its offset still arrive.
  let shortened = false;
  try {
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) break;
      let text = decoder.decode(chunk.value, { stream: true });
      if (shortened) {
        const end = text.indexOf("\n");
        if (end === -1) continue;
        text = ` (cut)${text.slice(end)}`;
        shortened = false;
      }
      buffer += text;
      let newline: number;
      while ((newline = buffer.indexOf("\n")) !== -1) {
        const line = buffer.slice(0, newline).replace(/\r$/, "");
        buffer = buffer.slice(newline + 1);
        if (line === "") {
          if (data.length > 0) await onFrame({ id, event: event || "message", data: data.join("\n") });
          id = undefined;
          event = "";
          data = [];
          continue;
        }
        if (line.startsWith(":")) continue;
        const colon = line.indexOf(":");
        const name = colon === -1 ? line : line.slice(0, colon);
        const value = colon === -1 ? "" : line.slice(colon + 1).replace(/^ /, "");
        if (name === "data") data.push(value);
        else if (name === "event") event = value;
        else if (name === "id") id = value;
      }
      if (buffer.length > MAX_LINE) {
        buffer = buffer.slice(0, MAX_LINE);
        shortened = true;
      }
    }
    // An unterminated trailing frame is incomplete by definition and is not delivered.
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export interface ReconnectOptions {
  signal: AbortSignal;
  /** Initial delay before reconnecting; doubles up to `maxReconnectMs`, resets after a frame. */
  reconnectMs?: number;
  maxReconnectMs?: number;
  onError?: (error: unknown) => void;
}

/** Resolves after `ms`, or at once when `signal` aborts. */
export function sleep(ms: number, signal: AbortSignal): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  if (signal.aborted) return Promise.resolve();
  const done = () => {
    clearTimeout(timer);
    signal.removeEventListener("abort", done);
    resolve();
  };
  const timer = setTimeout(done, ms);
  signal.addEventListener("abort", done, { once: true });
  return promise;
}

/** Errors no retry can fix: missing configuration, bad credentials, missing access or object, ambiguous job ID (409). */
export function isPermanent(error: unknown): boolean {
  return error instanceof ConfigError || (error instanceof WhApiError && [400, 401, 403, 404, 409, 422].includes(error.status));
}

export interface EventStreamOptions extends ReconnectOptions {
  recipient: string;
  /** Last consumed sequence; events with a greater sequence are delivered. */
  after: number;
  onEvent: (event: WhEvent) => Promise<void> | void;
  /** Called after each consumed event with its sequence, e.g. to persist the cursor. */
  onCursor?: (after: number) => Promise<void> | void;
}

/**
 * Follows `/events` until aborted, reconnecting with `after=<last sequence>`.
 * Resolves when aborted; rejects only on permanent API errors (401/403/404/...).
 */
export async function followEvents(api: WhApi, options: EventStreamOptions): Promise<void> {
  const { signal } = options;
  const base = options.reconnectMs ?? 1000;
  let delay = base;
  let after = options.after;
  while (!signal.aborted) {
    try {
      const response = await api.fetchRaw("/events", {
        query: { after, recipient: options.recipient },
        headers: { Accept: "text/event-stream" },
        signal,
      });
      if (!response.body) throw new Error("Event stream has no body");
      await readSse(response.body, async (frame) => {
        if (frame.event !== "wh-event") return;
        const event: WhEvent = JSON.parse(frame.data);
        if (!Number.isSafeInteger(event.sequence) || event.sequence <= after) return;
        await options.onEvent(event);
        after = event.sequence;
        delay = base;
        await options.onCursor?.(after);
      });
    } catch (error) {
      if (signal.aborted) return;
      if (isPermanent(error)) throw error;
      options.onError?.(error);
    }
    await sleep(delay, signal);
    delay = Math.min(delay * 2, options.maxReconnectMs ?? 30_000);
  }
}

export interface LogStreamOptions extends ReconnectOptions {
  /** Byte offset to start after; the whole log when omitted. */
  after?: number;
  onLine: (line: string) => Promise<void> | void;
}

/**
 * Streams `/jobs/{id}/logs/stream` until the server sends `event: end` (job
 * terminal) or the signal aborts. Each `log` frame carries `id: <byte offset
 * after the line>` (CONTRACTS §4.4); a dropped connection — including a clean
 * close without `end` — resumes with `after=<last offset>` (also sent as
 * `Last-Event-ID`), and frames at or before that offset are not redelivered.
 * Keepalive comments are ignored by `readSse`. Resolves to the offset after the
 * last delivered line (`after` when there was none).
 */
export async function followJobLogs(api: WhApi, jobId: string, options: LogStreamOptions): Promise<number | undefined> {
  const { signal } = options;
  const base = options.reconnectMs ?? 1000;
  let delay = base;
  let offset = options.after;
  while (!signal.aborted) {
    let ended = false;
    try {
      const cursor = offset === undefined ? undefined : String(offset);
      const response = await api.fetchRaw(`/jobs/${encodeURIComponent(jobId)}/logs/stream`, {
        query: { after: cursor },
        headers: cursor === undefined ? { Accept: "text/event-stream" } : { Accept: "text/event-stream", "Last-Event-ID": cursor },
        signal,
      });
      if (!response.body) throw new Error("Log stream has no body");
      await readSse(response.body, async (frame) => {
        if (frame.event === "end") {
          ended = true;
          return;
        }
        if (frame.event !== "log") return;
        const id = frame.id !== undefined && /^\d+$/.test(frame.id) ? Number(frame.id) : undefined;
        if (id !== undefined && offset !== undefined && id <= offset) return;
        await options.onLine(frame.data);
        if (id !== undefined) offset = id;
        delay = base;
      });
      if (ended) return offset;
      throw new Error("Log stream closed before the job ended");
    } catch (error) {
      if (signal.aborted) return offset;
      if (isPermanent(error)) throw error;
      options.onError?.(error);
    }
    await sleep(delay, signal);
    delay = Math.min(delay * 2, options.maxReconnectMs ?? 30_000);
  }
  return offset;
}
