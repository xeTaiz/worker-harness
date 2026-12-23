import { afterEach, describe, expect, test } from "bun:test";
import { WhApi, WhApiError } from "../src/api.ts";
import { followEvents, followJobLogs, readSse, type SseFrame } from "../src/sse.ts";
import type { WhEvent } from "../src/types.ts";
import { sseResponse, startFakeApi, TEST_KEY, type FakeApi } from "./fake-api.ts";

let fake: FakeApi | undefined;
afterEach(() => fake?.stop());

function event(sequence: number): WhEvent {
  return { sequence, type: "job_finished", worker_id: "w", job_id: `j${sequence}`, lease_id: null, recipient: null, details: {}, created_at: 10 };
}

function frame(e: WhEvent): string {
  return `id: ${e.sequence}\nevent: wh-event\ndata: ${JSON.stringify(e)}\n\n`;
}

test("readSse joins data lines, skips comments and drops an unterminated frame", async () => {
  const stream = new Response(": keepalive\n\nevent: log\ndata: a\ndata: b\r\n\nid: 7\nevent: log\ndata: c\n\ndata: partial").body!;
  const frames: SseFrame[] = [];
  await readSse(stream, (f) => void frames.push(f));
  expect(frames).toEqual([
    { id: undefined, event: "log", data: "a\nb" },
    { id: "7", event: "log", data: "c" },
  ]);
});

describe("followEvents", () => {
  test("reconnects after a dropped stream with after=<last consumed sequence>", async () => {
    const controller = new AbortController();
    const received: number[] = [];
    let connections = 0;
    fake = startFakeApi({
      "GET /events": () => {
        connections += 1;
        const stream = sseResponse();
        if (connections === 1) {
          stream.send(frame(event(1)) + frame(event(2)));
          stream.close();
        } else {
          // A duplicate replay must not be delivered twice.
          stream.send(frame(event(2)) + frame(event(3)));
        }
        return stream.response;
      },
    });
    const cursors: number[] = [];
    const done = followEvents(fake.api, {
      recipient: "r-1",
      after: 0,
      signal: controller.signal,
      reconnectMs: 5,
      onEvent: (e) => {
        received.push(e.sequence);
        if (e.sequence === 3) controller.abort();
      },
      onCursor: (after) => void cursors.push(after),
    });
    await done;
    expect(received).toEqual([1, 2, 3]);
    expect(cursors).toEqual([1, 2, 3]);
    expect(fake.requests.map((r) => r.query)).toEqual([
      { after: "0", recipient: "r-1" },
      { after: "2", recipient: "r-1" },
    ]);
  });

  test("a failed delivery does not advance the cursor, so the event is replayed", async () => {
    const controller = new AbortController();
    let attempts = 0;
    fake = startFakeApi({
      "GET /events": () => {
        const stream = sseResponse();
        stream.send(frame(event(5)));
        stream.close();
        return stream.response;
      },
    });
    await followEvents(fake.api, {
      recipient: "r",
      after: 4,
      signal: controller.signal,
      reconnectMs: 5,
      onError: () => {},
      onEvent: () => {
        attempts += 1;
        if (attempts === 1) throw new Error("host busy");
        controller.abort();
      },
    });
    expect(attempts).toBe(2);
    expect(fake.requests.map((r) => r.query.after)).toEqual(["4", "4"]);
  });

  test("a revoked key stops the stream instead of reconnecting forever", async () => {
    fake = startFakeApi({ "GET /events": () => Response.json({ detail: { code: "UNAUTHENTICATED", message: "revoked" } }, { status: 401 }) });
    const error = await followEvents(fake.api, { recipient: "r", after: 0, signal: new AbortController().signal, reconnectMs: 5, onEvent: () => {} }).catch(
      (e: unknown) => e,
    );
    expect(error).toBeInstanceOf(WhApiError);
    expect(fake.requests).toHaveLength(1);
  });

  test("server errors are retried", async () => {
    const controller = new AbortController();
    let calls = 0;
    const errors: unknown[] = [];
    fake = startFakeApi({
      "GET /events": () => {
        calls += 1;
        if (calls < 3) return new Response("down", { status: 503 });
        const stream = sseResponse();
        stream.send(frame(event(1)));
        return stream.response;
      },
    });
    await followEvents(fake.api, {
      recipient: "r",
      after: 0,
      signal: controller.signal,
      reconnectMs: 2,
      onError: (e) => void errors.push(e),
      onEvent: () => controller.abort(),
    });
    expect(calls).toBe(3);
    expect(errors).toHaveLength(2);
  });
});

describe("followJobLogs", () => {
  test("a line over 1 MiB is shortened, and the lines after it still arrive", async () => {
    const bytes = new TextEncoder().encode(`event: log\nid: 5\ndata: ${"x".repeat(3 << 20)}\n\nevent: log\nid: 9\ndata: next\n\nevent: end\ndata: finished\n\n`);
    let sent = 0;
    const body = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (sent >= bytes.length) return controller.close();
        controller.enqueue(bytes.slice(sent, (sent += 1 << 16)));
      },
    });
    let calls = 0;
    const api = new WhApi({
      connection: () => ({ baseUrl: "https://wh.test", apiKey: TEST_KEY }),
      fetch: async () => {
        if (++calls > 1) throw new WhApiError(404, "RECONNECTED", "the stream was read again");
        return new Response(body);
      },
    });
    const lines: string[] = [];
    expect(await followJobLogs(api, "j", { signal: new AbortController().signal, reconnectMs: 1, onLine: (line) => void lines.push(line) })).toBe(9);
    expect(lines.map((line) => line.length < 100 ? line : `${line.slice(0, 3)}…${line.slice(-7)}`)).toEqual(["xxx…x (cut)", "next"]);
    expect(lines[0].length).toBeLessThanOrEqual((1 << 20) + 10);
  });

  function streamingFetch(responses: (() => Response)[], calls: { url: URL; headers: Headers }[]) {
    return async (input: string, init: RequestInit) => {
      calls.push({ url: new URL(input), headers: new Headers(init.headers) });
      return responses[calls.length - 1]!();
    };
  }
  const sse = (body: ConstructorParameters<typeof Response>[0]) => new Response(body, { headers: { "content-type": "text/event-stream" } });

  test("resumes after the last byte offset on a transport failure and ends at event: end", async () => {
    const calls: { url: URL; headers: Headers }[] = [];
    const encoder = new TextEncoder();
    const resetting = () => {
      // Frames arrive, then the connection resets mid-stream on the next read.
      let reads = 0;
      return sse(new ReadableStream<Uint8Array>({
        pull(controller) {
          reads += 1;
          if (reads === 1) controller.enqueue(encoder.encode(": keepalive\n\nid: 6\nevent: log\ndata: first\n\nid: 13\nevent: log\ndata: second\n\n"));
          else controller.error(new Error("connection reset"));
        },
      }));
    };
    // The server replays from the cursor; a frame at or before it is never redelivered.
    const resumed = () => sse(": keepalive\n\nid: 13\nevent: log\ndata: second\n\nid: 19\nevent: log\ndata: third\n\nevent: end\ndata: finished\n\n");
    const api = new WhApi({ connection: () => ({ baseUrl: "http://127.0.0.1:9", apiKey: TEST_KEY }), fetch: streamingFetch([resetting, resumed], calls) });
    const lines: string[] = [];
    const errors: unknown[] = [];
    await followJobLogs(api, "j1", { signal: new AbortController().signal, reconnectMs: 1, onError: (e) => void errors.push(e), onLine: (l) => void lines.push(l) });
    expect(lines).toEqual(["first", "second", "third"]);
    expect(errors).toHaveLength(1);
    expect(calls.map((c) => c.url.pathname)).toEqual(["/api/v1/jobs/j1/logs/stream", "/api/v1/jobs/j1/logs/stream"]);
    expect(calls.map((c) => c.url.searchParams.get("after"))).toEqual([null, "13"]);
    expect(calls[1]!.headers.get("last-event-id")).toBe("13");
  });

  test("a clean close without event: end reconnects from the cursor instead of returning early", async () => {
    const calls: { url: URL; headers: Headers }[] = [];
    const api = new WhApi({
      connection: () => ({ baseUrl: "http://127.0.0.1:9", apiKey: TEST_KEY }),
      fetch: streamingFetch([
        () => sse("id: 4\nevent: log\ndata: abc\n\n: keepalive\n\n"),
        () => sse("event: end\ndata: finished\n\n"),
      ], calls),
    });
    const lines: string[] = [];
    await followJobLogs(api, "j1", { signal: new AbortController().signal, reconnectMs: 1, onError: () => {}, onLine: (l) => void lines.push(l) });
    expect(lines).toEqual(["abc"]);
    expect(calls.map((c) => c.url.searchParams.get("after"))).toEqual([null, "4"]);
  });
});
