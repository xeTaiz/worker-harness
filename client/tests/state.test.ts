/** Several processes with one state file, as all Claude Code sessions of a machine have. */
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { chmodSync, closeSync, existsSync, mkdtempSync, openSync, readdirSync, rmSync } from "node:fs";
import { basename, dirname, join } from "node:path";
import type { AsyncJobContext } from "../src/extension/host.ts";
import { tryFlock } from "../src/flock.ts";
import { startMcpServer } from "../src/mcp/server.ts";
import { startEventRelay, type EventRelay, type Notification } from "../src/notifications.ts";
import { SessionStore } from "../src/state.ts";
import type { WhEvent } from "../src/types.ts";
import { job, worker } from "./fixtures.ts";
import { sseResponse, startFakeApi, type FakeApi, type RouteHandler, type SseStream } from "./fake-api.ts";

let fake: FakeApi | undefined;
let relays: EventRelay[] = [];
afterEach(() => {
  for (const relay of relays) relay.stop();
  relays = [];
  fake?.stop();
});

let count = 0;
const newKey = () => `state-${++count}`;

describe("one state file for several processes", () => {
  test("no change is lost, and a new file gets one recipient", async () => {
    const key = newKey();
    const script = `
      import { SessionStore } from ${JSON.stringify(join(import.meta.dir, "../src/state.ts"))};
      const store = new SessionStore(${JSON.stringify(key)});
      const recipient = store.load().recipient;
      for (let i = 0; i < 100; i++) store.update(({ watches }) => ({ watches: [...watches, { job_id: process.argv.at(-1), pattern: String(i) }] }));
      console.log(recipient);`;
    const children = ["a", "b", "c", "d"].map((name) => Bun.spawn([process.execPath, "-e", script, name], { env: process.env, stdout: "pipe", stderr: "inherit" }));
    const recipients = await Promise.all(children.map((child) => new Response(child.stdout).text()));
    expect(new Set(recipients).size).toBe(1);
    expect(new SessionStore(key).load().watches).toHaveLength(400);
  });

  test("a killed process leaves no lock behind", async () => {
    const key = newKey();
    const script = `
      import { SessionStore } from ${JSON.stringify(join(import.meta.dir, "../src/state.ts"))};
      new SessionStore(${JSON.stringify(key)}).update(() => { console.log("locked"); for (;;); });`;
    const child = Bun.spawn([process.execPath, "-e", script], { env: process.env, stdout: "pipe" });
    await child.stdout.getReader().read();
    child.kill("SIGKILL");
    await child.exited;
    new SessionStore(key).update(() => ({ after: 7 }));
    expect(new SessionStore(key).load().after).toBe(7);
  });

  test("a slower process does not set the cursor back", async () => {
    const streams: SseStream[] = [];
    fake = startFakeApi({
      "GET /events": () => {
        streams.push(sseResponse());
        return streams.at(-1)!.response;
      },
    });
    const store = new SessionStore(newKey());
    const delivered = Promise.withResolvers<void>();
    const relay = startEventRelay({
      api: fake.api,
      store,
      deliver: ({ meta }) => {
        // Another process has consumed more events meanwhile.
        if (meta.event_id === "1") store.update(() => ({ after: 3 }));
        else delivered.resolve();
      },
    });
    relays.push(relay);
    while (!streams.length) await fake.api.listWorkers().catch(() => {});
    for (const sequence of [1, 2]) {
      const event = { sequence, type: "worker_ready", worker_id: "w", job_id: null, lease_id: null, recipient: null, details: {}, created_at: Date.now() / 1000 + 60 };
      streams[0].send(`event: wh-event\ndata: ${JSON.stringify(event)}\n\n`);
    }
    await delivered.promise;
    expect(store.load().after).toBe(3);
  });
});

test("a held lock differs from one that is not supported", () => {
  const dir = mkdtempSync("/tmp/wh-flock-");
  const [first, second] = [openSync(join(dir, "lock"), "a"), openSync(join(dir, "lock"), "a")];
  try {
    expect([tryFlock(first), tryFlock(second)]).toEqual([true, false]);
    closeSync(second);
    // Any other error, here EBADF, stands for a file system without flock.
    expect(tryFlock(second)).toBeNull();
  } finally {
    closeSync(first);
    rmSync(dir, { recursive: true });
  }
});

describe("the end of a job, while the state cannot be written", () => {
  const event: WhEvent = { sequence: 1, type: "job_finished", worker_id: "w-1", job_id: "j-1", lease_id: null, recipient: null, details: {}, created_at: Date.now() / 1000 + 60 };
  let home: string;
  let store: SessionStore;
  beforeEach(() => {
    home = mkdtempSync("/tmp/wh-state-");
    store = new SessionStore("s", { XDG_STATE_HOME: home });
    store.load();
  });
  afterEach(() => {
    chmodSync(dirname(store.path), 0o700);
    rmSync(home, { recursive: true });
  });

  test("is delivered once, and only the save is repeated, with a growing pause", async () => {
    fake = startFakeApi({ "GET /events": () => sseResponse().response });
    store.update(() => ({ results: [{ job_id: "j-1", host_job_id: "h", since: 1, event }] }));
    chmodSync(dirname(store.path), 0o500);
    const times: number[] = [];
    const failedOften = Promise.withResolvers<void>();
    let deliveries = 0;
    relays.push(
      startEventRelay({
        api: fake.api,
        store,
        confirmMs: 1,
        results: { isShown: () => false, isIdle: () => true },
        deliver: () => void deliveries++,
        onError: () => {
          if (times.push(performance.now()) === 7) failedOften.resolve();
        },
      }),
    );
    await failedOften.promise;
    expect(deliveries).toBe(1);
    // 2 + 4 + 8 + 16 + 32 + 64 ms, instead of 1 ms each.
    expect(times[6] - times[0]).toBeGreaterThan(100);
    chmodSync(dirname(store.path), 0o700);
    while (store.load().results.length) await fake.api.listWorkers().catch(() => {});
    expect(deliveries).toBe(1);
  });

  test("is delivered once when the save fails already as the event arrives, and later events follow", async () => {
    const later = (sequence: number): WhEvent => ({ ...event, sequence, type: "worker_ready", job_id: null });
    // The relay reconnects after each event whose position it cannot save.
    fake = startFakeApi({
      "GET /events": ({ query }) => {
        const stream = sseResponse();
        for (const next of [event, later(2), later(3)]) if (next.sequence > Number(query.after)) stream.send(`event: wh-event\ndata: ${JSON.stringify(next)}\n\n`);
        return stream.response;
      },
    });
    store.update(() => ({ results: [{ job_id: "j-1", host_job_id: "h", since: 1 }] }));
    chmodSync(dirname(store.path), 0o500);
    const delivered: string[] = [];
    const last = Promise.withResolvers<void>();
    const deliver = ({ meta }: Notification) => {
      if (delivered.push(meta.event_id) === 3) last.resolve();
    };
    relays.push(startEventRelay({ api: fake.api, store, confirmMs: 1, reconnectMs: 1, results: { isShown: () => false, isIdle: () => true }, deliver }));
    await last.promise;
    expect(delivered).toEqual(["1", "2", "3"]);
    expect(store.load().after).toBe(0);
  });

  test("a refused delivery is repeated with a growing pause until it is accepted", async () => {
    fake = startFakeApi({ "GET /events": () => sseResponse().response });
    store.update(() => ({ results: [{ job_id: "j-1", host_job_id: "h", since: 1, event }] }));
    const times: number[] = [];
    const deliver = () => {
      if (times.push(performance.now()) < 7) throw new Error("host busy");
    };
    relays.push(startEventRelay({ api: fake.api, store, confirmMs: 1, results: { isShown: () => false, isIdle: () => true }, deliver }));
    while (store.load().results.length) await fake.api.listWorkers().catch(() => {});
    expect(times).toHaveLength(7);
    expect(times[6] - times[0]).toBeGreaterThan(100);
  });

  test("comes as an event when the hand-over to the host cannot be saved", async () => {
    const stream = sseResponse();
    fake = startFakeApi({
      "GET /events": () => stream.response,
      "GET /jobs/j-1": () => Response.json(job({ state: "finished", exit_code: 0 })),
      "GET /jobs/j-1/logs": () => Response.json({ lines: [], truncated: false, next_offset: 0 }),
    });
    const delivered = Promise.withResolvers<Notification>();
    const relay = startEventRelay({ api: fake.api, store, results: { isShown: () => false, isIdle: () => true }, deliver: delivered.resolve });
    relays.push(relay);
    chmodSync(dirname(store.path), 0o500);
    const context: AsyncJobContext = { signal: new AbortController().signal, isShutdown: () => false, reportProgress: async () => {} };
    let result: Promise<string> | undefined;
    relay.trackJob(job({ state: "running" }), (_label, run) => {
      result = run(context);
      return "h";
    });
    await expect(result!).rejects.toThrow(/^Tracking of job j-1 failed \(EACCES.*its end is reported as an event\.$/);
    stream.send(`event: wh-event\ndata: ${JSON.stringify(event)}\n\n`);
    expect((await delivered.promise).content).toContain("job_finished");
  });
});

describe("a watch that several relays know", () => {
  function setup() {
    const logs: SseStream[] = [];
    fake = startFakeApi({
      "GET /events": () => sseResponse().response,
      "GET /jobs/j-1/logs/stream": () => {
        logs.push(sseResponse());
        return logs.at(-1)!.response;
      },
    });
    const key = newKey();
    const matches: string[] = [];
    const start = (name: string, deliver = (_notification: Notification) => {}) => {
      const relay = startEventRelay({
        api: fake!.api,
        // Each process has its own store object, so also its own open lock files.
        store: new SessionStore(key),
        reconnectMs: 5,
        takeoverMs: 5,
        deliver: (notification) => {
          deliver(notification);
          matches.push(name);
        },
      });
      relays.push(relay);
      return relay;
    };
    const roundTrips = async (times: number) => {
      for (let i = 0; i < times; i++) await fake!.api.listWorkers().catch(() => {});
    };
    const until = async (condition: () => boolean) => {
      while (!condition()) await roundTrips(1);
    };
    return { logs, matches, start, until, roundTrips, store: new SessionStore(key) };
  }

  test("is followed and delivered by one of them, and its lock file goes away", async () => {
    const { logs, matches, start, until, roundTrips, store } = setup();
    start("asked").watchLog("j-1", "epoch");
    start("other");
    await until(() => logs.length > 0);
    await roundTrips(20);
    expect(logs).toHaveLength(1);
    logs[0].send("event: log\nid: 1\ndata: epoch 1\n\n");
    await until(() => matches.length > 0);
    await roundTrips(20);
    expect(matches).toEqual(["asked"]);
    expect(logs).toHaveLength(1);
    expect(store.load().watches).toEqual([]);
    const files = readdirSync(dirname(store.path)).filter((name) => name.startsWith(basename(store.path)));
    expect(files.sort()).toEqual([basename(store.path), `${basename(store.path)}.lock`]);
  });

  test("is taken over when the relay that followed it ends", async () => {
    const { logs, matches, start, until } = setup();
    const first = start("first");
    first.watchLog("j-1", "epoch");
    start("second");
    await until(() => logs.length === 1);
    first.stop();
    await until(() => logs.length === 2);
    logs[1].send("event: log\nid: 1\ndata: epoch 1\n\n");
    await until(() => matches.length > 0);
    expect(matches).toEqual(["second"]);
  });

  test("is taken over by a relay that had started before the watch was opened", async () => {
    const { logs, matches, start, until } = setup();
    start("older");
    const first = start("first");
    first.watchLog("j-1", "epoch");
    await until(() => logs.length === 1);
    first.stop();
    await until(() => logs.length === 2);
    logs[1].send("event: log\nid: 1\ndata: epoch 1\n\n");
    await until(() => matches.length > 0);
    expect(matches).toEqual(["older"]);
  });

  test("is not delivered when another process has removed it", async () => {
    const { logs, matches, start, until, roundTrips, store } = setup();
    start("late").watchLog("j-1", "epoch");
    await until(() => logs.length > 0);
    store.update(() => ({ watches: [] }));
    logs[0].send("event: log\nid: 1\ndata: epoch 1\n\n");
    await roundTrips(20);
    expect(matches).toEqual([]);
  });

  test("stays open when its delivery fails", async () => {
    const { logs, matches, start, until, store } = setup();
    let attempts = 0;
    start("busy", () => {
      // During the delivery the watch belongs to nobody else.
      expect(store.load().watches).toEqual([]);
      if (++attempts === 1) throw new Error("host busy");
    }).watchLog("j-1", "epoch");
    await until(() => logs.length === 1);
    logs[0].send("event: log\nid: 1\ndata: epoch 1\n\n");
    await until(() => logs.length === 2);
    expect(store.load().watches).toHaveLength(1);
    logs[1].send("event: log\nid: 1\ndata: epoch 1\n\n");
    await until(() => matches.length > 0);
    expect(attempts).toBe(2);
    expect(existsSync(store.path)).toBe(true);
  });
});

test("MCP: when the event stream has ended for good, `run` recommends `wh wait`", async () => {
  const routes: Record<string, RouteHandler> = {
    "GET /workers": () => Response.json([worker()]),
    "POST /jobs": () => Response.json(job({ state: "running" }), { status: 201 }),
    "GET /events": () => Response.json({ detail: { code: "UNAUTHENTICATED", message: "replaced" } }, { status: 401 }),
  };
  fake = startFakeApi(routes);
  const ended = Promise.withResolvers<void>();
  const [clientSide, serverSide] = InMemoryTransport.createLinkedPair();
  const running = await startMcpServer(serverSide, { api: fake.api, localHash: null, sessionKey: newKey(), log: () => ended.resolve() });
  const client = new Client({ name: "test", version: "1" });
  await client.connect(clientSide);
  await ended.promise;
  const run = (extra: object = {}) => client.callTool({ name: "wh_dispatch", arguments: { action: "run", worker: "w-1", name: "n", command: "x", min_ram_gb: 1, min_cpus: 1, ...extra } });
  expect(JSON.stringify(await run())).toContain("This session receives no events. Wait for its end with `wh wait j-1`");
  expect(await run({ notify: "x" })).toMatchObject({ isError: true });
  await running.close();
});
