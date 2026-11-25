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
  test("resumes after the last log id on a transport failure and ends when the server closes the stream", async () => {
    const calls: { url: URL; headers: Headers }[] = [];
    const encoder = new TextEncoder();
    const fetchStub = async (input: string, init: RequestInit) => {
      calls.push({ url: new URL(input), headers: new Headers(init.headers) });
      if (calls.length > 1) return new Response("id: 3\nevent: log\ndata: third\n\n", { headers: { "content-type": "text/event-stream" } });
      // Frames arrive, then the connection resets mid-stream on the next read.
      let reads = 0;
      const body = new ReadableStream<Uint8Array>({
        pull(controller) {
          reads += 1;
          if (reads === 1) controller.enqueue(encoder.encode("id: 1\nevent: log\ndata: first\n\nid: 2\nevent: log\ndata: second\n\n"));
          else controller.error(new Error("connection reset"));
        },
      });
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    };
    const api = new WhApi({ connection: () => ({ baseUrl: "http://127.0.0.1:9", apiKey: TEST_KEY }), fetch: fetchStub });
    const lines: string[] = [];
    const errors: unknown[] = [];
    await followJobLogs(api, "j1", { signal: new AbortController().signal, reconnectMs: 1, onError: (e) => void errors.push(e), onLine: (l) => void lines.push(l) });
    expect(lines).toEqual(["first", "second", "third"]);
    expect(errors).toHaveLength(1);
    expect(calls.map((c) => c.url.pathname)).toEqual(["/api/v1/jobs/j1/logs/stream", "/api/v1/jobs/j1/logs/stream"]);
    expect(calls.map((c) => c.url.searchParams.get("after"))).toEqual([null, "2"]);
    expect(calls[1].headers.get("last-event-id")).toBe("2");
  });
});
