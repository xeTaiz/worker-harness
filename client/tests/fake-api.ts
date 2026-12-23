/** Loopback fake control API recording every request (test-only). */
import { WhApi } from "../src/api.ts";

export interface RecordedRequest {
  method: string;
  path: string;
  query: Record<string, string>;
  headers: Headers;
  body: unknown;
}

export type RouteHandler = (request: RecordedRequest) => Response | Promise<Response>;

export interface FakeApi {
  baseUrl: string;
  requests: RecordedRequest[];
  api: WhApi;
  stop(): void;
}

export const TEST_KEY = `whk_${"t".repeat(43)}`;

/** `routes` keys are `"METHOD /path"` relative to `/api/v1`. */
export function startFakeApi(routes: Record<string, RouteHandler>): FakeApi {
  const requests: RecordedRequest[] = [];
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    idleTimeout: 0,
    async fetch(request) {
      const url = new URL(request.url);
      const text = await request.text();
      const recorded: RecordedRequest = {
        method: request.method,
        path: url.pathname.replace(/^\/api\/v1/, ""),
        query: Object.fromEntries(url.searchParams),
        headers: request.headers,
        body: text ? JSON.parse(text) : undefined,
      };
      requests.push(recorded);
      if (request.headers.get("authorization") !== `Bearer ${TEST_KEY}`) {
        return Response.json({ detail: { code: "UNAUTHENTICATED", message: "bad key" } }, { status: 401 });
      }
      const handler = routes[`${recorded.method} ${recorded.path}`];
      if (!handler) return Response.json({ detail: { code: "NOT_FOUND", message: `no route ${recorded.method} ${recorded.path}` } }, { status: 404 });
      return handler(recorded);
    },
  });
  const baseUrl = `http://127.0.0.1:${server.port}`;
  return {
    baseUrl,
    requests,
    api: new WhApi({ connection: () => ({ baseUrl, apiKey: TEST_KEY }) }),
    stop: () => server.stop(true),
  };
}

export interface SseStream {
  response: Response;
  /** Dropped when the client has disconnected. */
  send(frame: string): void;
  close(): void;
}

/** An SSE response whose body the test writes frame by frame. */
export function sseResponse(): SseStream {
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  let disconnected = false;
  const body = new ReadableStream<Uint8Array>({
    start(c) {
      controller = c;
    },
    cancel() {
      disconnected = true;
    },
  });
  const encoder = new TextEncoder();
  return {
    response: new Response(body, { headers: { "content-type": "text/event-stream" } }),
    send: (frame) => {
      if (!disconnected) controller.enqueue(encoder.encode(frame));
    },
    close: () => controller.close(),
  };
}
