import { expect, test } from "bun:test";
import { join } from "node:path";
import { CallToolResultSchema, InitializeResultSchema, JSONRPCMessageSchema, ListToolsResultSchema } from "@modelcontextprotocol/sdk/types.js";
import { job, worker } from "./fixtures.ts";
import { sseResponse, startFakeApi, TEST_KEY } from "./fake-api.ts";

const entrypoint = join(import.meta.dir, "..", "src", "mcp", "main.ts");

test("refuses to start without a client key and keeps stdout clean", async () => {
  const child = Bun.spawn([process.execPath, entrypoint], { stdout: "pipe", stderr: "pipe" });
  const [code, stdout, stderr] = await Promise.all([child.exited, new Response(child.stdout).text(), new Response(child.stderr).text()]);
  expect(code).toBe(1);
  expect(stdout).toBe("");
  expect(stderr).toContain("--client-key NAME");
});

test("stdio server lists both tools, executes a call and pushes events as channel notifications", async () => {
  const event = { sequence: 4, type: "job_finished", worker_id: "w-1", job_id: "j-1", lease_id: null, recipient: null, details: { exit_code: 0 }, created_at: Date.now() / 1000 + 60 };
  const fake = startFakeApi({
    "GET /workers": () => Response.json([worker()]),
    "GET /storages": () => Response.json([]),
    "GET /leases": () => Response.json([]),
    "POST /jobs": () => Response.json(job({ state: "running" }), { status: 201 }),
    "GET /jobs/j-1/logs/stream": () => {
      const stream = sseResponse();
      stream.send("event: log\nid: 8\ndata: epoch 1\n\nevent: log\nid: 16\ndata: epoch 2\n\n");
      return stream.response;
    },
    "GET /events": () => {
      const stream = sseResponse();
      stream.send(`id: 4\nevent: wh-event\ndata: ${JSON.stringify(event)}\n\n`);
      return stream.response;
    },
  });
  const env: Record<string, string | undefined> = { ...process.env, WH_ORCHESTRATOR_URL: fake.baseUrl, WH_API_KEY: TEST_KEY };
  const child = Bun.spawn([process.execPath, entrypoint, "--client-key", "stdio-test"], { env, stdin: "pipe", stdout: "pipe", stderr: "pipe" });
  const stderr = new Response(child.stderr).text();

  const responses = new Map<number, PromiseWithResolvers<unknown>>();
  const notifications: { method: string; params: unknown }[] = [];
  const notified = Promise.withResolvers<void>();
  const matched = Promise.withResolvers<void>();
  const reader = (async () => {
    const decoder = new TextDecoder();
    let buffer = "";
    for await (const chunk of child.stdout) {
      buffer += decoder.decode(chunk, { stream: true });
      let newline: number;
      while ((newline = buffer.indexOf("\n")) !== -1) {
        const message = JSONRPCMessageSchema.parse(JSON.parse(buffer.slice(0, newline)));
        buffer = buffer.slice(newline + 1);
        if ("id" in message && typeof message.id === "number") {
          responses.get(message.id)?.resolve("result" in message ? message.result : message);
        } else if ("method" in message) {
          notifications.push({ method: message.method, params: message.params });
          if (message.method === "notifications/claude/channel") (JSON.stringify(message.params).includes("log_match") ? matched : notified).resolve();
        }
      }
    }
    expect(buffer.trim()).toBe("");
  })();
  let nextId = 0;
  const send = (message: unknown) => {
    child.stdin.write(`${JSON.stringify(message)}\n`);
    child.stdin.flush();
  };
  const request = (method: string, params: unknown = {}) => {
    const id = ++nextId;
    const pending = Promise.withResolvers<unknown>();
    responses.set(id, pending);
    send({ jsonrpc: "2.0", id, method, params });
    return pending.promise;
  };

  try {
    const init = InitializeResultSchema.parse(
      await request("initialize", { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "test", version: "1" } }),
    );
    expect(init.serverInfo.name).toBe("worker-harness");
    expect(init.capabilities.experimental?.["claude/channel"]).toEqual({});
    send({ jsonrpc: "2.0", method: "notifications/initialized" });

    const listed = ListToolsResultSchema.parse(await request("tools/list"));
    expect(listed.tools.map((tool) => tool.name)).toEqual(["wh_read", "wh_dispatch"]);
    const readSchema = listed.tools[0].inputSchema;
    expect(readSchema.required).toEqual(["action"]);

    const called = CallToolResultSchema.parse(await request("tools/call", { name: "wh_read", arguments: { action: "workers" } }));
    expect(called.isError).not.toBe(true);
    expect(called.content[0]).toMatchObject({ type: "text" });
    expect(JSON.stringify(called.content)).toContain("gpu-box [shared, group shared]");

    const invalid = CallToolResultSchema.parse(await request("tools/call", { name: "wh_dispatch", arguments: { action: "workers_prune" } }));
    expect(invalid.isError).toBe(true);

    await notified.promise;
    const channel = notifications.find((n) => n.method === "notifications/claude/channel");
    expect(channel?.params).toMatchObject({ meta: { event_id: "4", event_type: "job_finished", job_id: "j-1" } });
    expect(fake.requests.filter((r) => r.path === "/workers")).toHaveLength(1);

    const submitted = CallToolResultSchema.parse(await request("tools/call", { name: "wh_dispatch", arguments: { action: "run", worker: "w-1", name: "train", command: "x", min_ram_gb: 1, min_cpus: 1, notify: "epoch 2" } }));
    expect(JSON.stringify(submitted.content)).toContain("reported to this session by itself, do not poll");
    await matched.promise;
    expect(notifications.at(-1)?.params).toMatchObject({ content: expect.stringContaining('"epoch 2"'), meta: { event_type: "log_match", job_id: "j-1" } });
  } finally {
    child.stdin.end();
    await child.exited;
    await reader;
    await stderr;
    fake.stop();
  }
}, 20_000);
