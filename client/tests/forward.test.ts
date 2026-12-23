import { afterEach, beforeEach, describe, expect, spyOn, test } from "bun:test";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, existsSync } from "node:fs";
import { join } from "node:path";
import { registerExtension } from "../src/extension/index.ts";
import type { DispatchResult, ToolRegistry } from "../src/extension/registry.ts";
import { SessionForwards, startForward, type ForwardOptions } from "../src/forward.ts";
import { acquireKey } from "../src/tailcat.ts";
import { createToolRegistry } from "../src/tools/actions.ts";
import { startFakeApi, TEST_KEY, type FakeApi, type RouteHandler } from "./fake-api.ts";
import { FakeHost } from "./fake-host.ts";
import { startFakeRelay } from "./fake-relay.ts";
import { localMachineIdHash } from "../src/machine.ts";
import type { WorkerView } from "../src/types.ts";
import { alive, freePort, installFakeTailcat, until, type FakeTailcat } from "./fake-tailcat.ts";
import { worker } from "./fixtures.ts";

const TIMING = { readyMs: 4000, probeMs: 30, probeTimeoutMs: 150, retryMs: 20, reconnectMs: 60_000 };
const tunnel = { id: "t-1", worker_id: "w-1", remote_port: 8080, name: "tb", origin: "https://0123456789ab.t.example", created_at: 1 };
const LOCAL_HASH = "a".repeat(64);
const MAP_URL = "data:application/json,{}";
const granted = () => Response.json({ address: "tc-addr", derpmap_url: MAP_URL });
const refusal = (status: number, code: string) => () => Response.json({ detail: { code, message: `${code} text` } }, { status });

let tailcat: FakeTailcat;
let fake: FakeApi;
let workers: WorkerView[];
let access: RouteHandler;
/** Access to the second worker, w-2. */
let otherAccess: RouteHandler;
let createTunnel: RouteHandler;
let port: number;
let forwards: SessionForwards;
let registry: ToolRegistry;

beforeEach(async () => {
  tailcat = installFakeTailcat();
  workers = [worker(), worker({ id: "w-2", name: "other-box", hostname: "wh-shared-2" })];
  access = granted;
  otherAccess = () => Response.json({ address: "tc-other", derpmap_url: MAP_URL });
  createTunnel = () => Response.json(tunnel, { status: 201 });
  fake = startFakeApi({
    "GET /workers": () => Response.json(workers),
    "POST /workers/w-1/ssh": (request) => access(request),
    "POST /workers/w-2/ssh": (request) => otherAccess(request),
    "GET /tunnels": () => Response.json([tunnel]),
    "POST /tunnels": (request) => createTunnel(request),
  });
  port = await freePort();
  use();
});
afterEach(async () => {
  await forwards.close();
  fake.stop();
  tailcat.cleanup();
});

function use(options: Partial<Pick<ForwardOptions, "env" | "timing">> = {}): void {
  forwards = new SessionForwards(fake.api, { env: tailcat.env, localHash: LOCAL_HASH, ...options, timing: { ...TIMING, ...options.timing } });
  registry = createToolRegistry(fake.api, LOCAL_HASH, forwards);
}
const call = (params: Record<string, unknown>, signal?: AbortSignal) => registry.dispatch.execute({ action: "tunnel", ...params }, { signal });
const add = (signal?: AbortSignal, ref = "gpu-box") => call({ op: "add", worker: ref, remote_port: port, name: "tb" }, signal);
const list = async () => (await call({ op: "list" })).text;
const localPort = (result: DispatchResult) => (result.details as { local_port: number }).local_port;
const running = () => tailcat.runs().filter((run) => alive(run.pid));
const grants = () => fake.requests.filter((request) => request.path === "/workers/w-1/ssh");
const fellBack = () => fake.requests.some((request) => request.method === "POST" && request.path === "/tunnels");

async function read(localPort: number): Promise<string> {
  let text = "";
  const closed = Promise.withResolvers<void>();
  await Bun.connect({ hostname: "127.0.0.1", port: localPort, socket: { data: (_socket, data) => void (text += data.toString()), close: () => closed.resolve() } });
  await closed.promise;
  return text;
}

describe("tunnel op=add", () => {
  test("opens a direct connection on the same port, lists it and removes it", async () => {
    const added = await add();
    expect(added.text).toBe(
      `Tunnel open: tb id=local-${port} worker=w-1 port ${port} → http://127.0.0.1:${port} (direct through tailcat, no login)\n` +
        "The URL is valid only on the machine where this session runs, until the session ends; use via=orchestrator for a browser elsewhere.",
    );
    expect(added.details).toMatchObject({ id: `local-${port}`, url: `http://127.0.0.1:${port}`, local_port: port });
    expect(await read(port)).toBe(`port ${port}`);
    const [run] = tailcat.runs();
    expect(run.args).toBe(`--key=wh-1 --derpmap-url=${MAP_URL} forward --bind=127.0.0.1 tc-addr ${port}:${port} 0:1`);
    expect(grants()[0].body).toEqual({ client_key: expect.stringMatching(/^nodekey:[0-9a-f]{64}$/) });

    // The same port again gives the open connection.
    expect((await add()).text).toContain(`id=local-${port} `);
    expect(tailcat.runs()).toHaveLength(1);

    expect((await call({ op: "list" })).text).toMatch(new RegExp(`^tb id=local-${port} [^\\n]*\\ntb id=t-1 `));
    expect((await call({ op: "remove", tunnel_id: `local-${port}` })).text).toBe(`Tunnel local-${port} removed.`);
    expect(alive(run.pid)).toBe(false);
    expect((await call({ op: "list" })).text).not.toContain("local-");
    expect(fellBack()).toBe(false);
  });

  test.each(["before the start", "just before tailcat listens"])("takes another port when the wanted one is taken %s", async (when) => {
    let other: { stop(closeActiveConnections?: boolean): void } | undefined;
    if (when === "before the start") other = Bun.listen({ hostname: "127.0.0.1", port, socket: { data() {}, open: (socket) => void socket.end("another program") } });
    else tailcat.setMode("steal");
    try {
      const { local_port } = (await add()).details as { local_port: number };
      expect(local_port).not.toBe(port);
      expect(await read(local_port)).toBe(`port ${port}`);
    } finally {
      other?.stop(true);
    }
  });

  test("via=orchestrator starts no tailcat", async () => {
    const result = await call({ op: "add", worker: "w-1", remote_port: 8080, name: "tb", via: "orchestrator" });
    expect(result.text).toStartWith("Tunnel created through the orchestrator: tb id=t-1");
    expect(result.text).not.toContain("Reason");
    expect(grants()).toHaveLength(0);
  });

  describe("falls back to the orchestrator and names the reason", () => {
    const expectFallback = async (reason: string) => {
      const { text } = await add();
      expect(text).toStartWith("Tunnel created through the orchestrator: tb id=t-1");
      expect(text).toContain(`\nNo direct connection, so this goes through the orchestrator. Reason: ${reason}`);
      expect((await call({ op: "list" })).text).not.toContain("local-");
    };

    test("tailcat is missing", async () => {
      use({ env: { ...tailcat.env, PATH: "/nonexistent" } });
      await expectFallback("tailcat is not installed");
      expect(grants()).toHaveLength(0);
    });

    test.each([
      [503, "RELAY_NOT_CONFIGURED"],
      [409, "WORKER_IMAGE_OUTDATED"],
      [502, "LISTENER_FAILED"],
    ])("%i %s", async (status, code) => {
      access = refusal(status, code);
      await expectFallback(`${code}: ${code} text`);
    });

    test.each(["mute", "dead"] as const)("not ready in time (%s)", async (mode) => {
      tailcat.setMode(mode);
      use({ timing: { readyMs: 600 } });
      await expectFallback("the direct connection was not ready within 0.6 s");
      expect(alive(tailcat.runs()[0].pid)).toBe(false);
    });

    test("the relay map cannot be loaded", async () => {
      const url = `http://127.0.0.1:${port}/derpmap.json`;
      access = () => Response.json({ address: "tc-addr", derpmap_url: url });
      await expectFallback(`the relay map ${url} cannot be loaded`);
      expect(alive(tailcat.runs()[0].pid)).toBe(false);
    });

    test("tailcat fails", async () => {
      tailcat.setMode("fail");
      await expectFallback("tailcat failed: no route to relay");
    });
  });

  test.each([
    [404, "NOT_FOUND"],
    [401, "UNAUTHENTICATED"],
    [409, "POOL_UNSUPPORTED"],
    [409, "WORKER_OFFLINE"],
  ])("%i %s is reported without a fallback", async (status, code) => {
    access = refusal(status, code);
    await expect(add()).rejects.toThrow(`${code} text`);
    expect(fellBack()).toBe(false);
  });

  test("names both errors when the fallback fails as well", async () => {
    access = refusal(503, "RELAY_NOT_CONFIGURED");
    createTunnel = refusal(500, "BROKEN");
    await expect(add()).rejects.toThrow("No direct connection (RELAY_NOT_CONFIGURED: RELAY_NOT_CONFIGURED text), and the orchestrator tunnel failed: BROKEN: BROKEN text");
  });

  test.each(["the call is cancelled", "the session ends"])("leaves nothing behind when %s during the start", async (how) => {
    tailcat.setMode("mute");
    const controller = new AbortController();
    const adding = add(controller.signal).catch((error: Error) => error);
    await until(() => tailcat.runs().length === 1);
    if (how === "the session ends") await registry.close();
    else controller.abort();
    expect(await adding).toMatchObject({ name: "AbortError" });
    expect(alive(tailcat.runs()[0].pid)).toBe(false);
    expect(fellBack()).toBe(false);
  });
});

describe("an open forward", () => {
  test("asks for access again every hour with the same key", async () => {
    const timers = spyOn(globalThis, "setInterval");
    try {
      await add();
      const renew = timers.mock.calls.find(([, delay]) => delay === 3_600_000)![0] as () => void;
      renew();
      await until(() => grants().length === 2);
      expect(grants()[1].body).toEqual(grants()[0].body);
      expect(tailcat.runs()).toHaveLength(1);
    } finally {
      timers.mockRestore();
    }
  });

  test("reconnects on the same port when the worker stops answering", async () => {
    await add();
    tailcat.setMode("dead");
    await until(() => tailcat.runs().length === 2);
    tailcat.setMode("");
    await until(() => tailcat.runs().length >= 2 && !alive(tailcat.runs()[0].pid));
    await until(() => forwards.current.list()[0].forward.downReason === null);
    expect(await read(port)).toBe(`port ${port}`);
    expect((await call({ op: "list" })).text).toContain(`http://127.0.0.1:${port} (direct`);
  });

  test("is listed as closed after access was revoked, and can be added again", async () => {
    await add();
    access = refusal(401, "UNAUTHENTICATED");
    tailcat.setMode("dead");
    await until(() => forwards.current.list()[0].lost !== null);
    expect((await call({ op: "list" })).text).toContain("CLOSED, the connection was lost: UNAUTHENTICATED: UNAUTHENTICATED text; add it again");
    expect(tailcat.runs().filter((run) => alive(run.pid))).toEqual([]);
    access = granted;
    tailcat.setMode("");
    expect((await add()).text).toContain("(direct through tailcat");
    expect(forwards.current.list()).toHaveLength(1);
  });

  test("is lost when the worker stays away", async () => {
    const forward = await startForward({ api: fake.api, worker: worker(), remotePort: port, env: tailcat.env, timing: { ...TIMING, reconnectMs: 200 } });
    access = refusal(409, "WORKER_OFFLINE");
    tailcat.setMode("dead");
    await expect(forward.done).rejects.toThrow("WORKER_OFFLINE text");
    // Its key is free again.
    const key = await acquireKey(tailcat.env);
    expect(key.name).toBe("wh-1");
    key.release();
  });
});

describe("local ports", () => {
  /** Ends the tailcat of w-1 and lets the worker stay away. */
  const takeDown = async () => {
    access = refusal(409, "WORKER_OFFLINE");
    process.kill(tailcat.runs()[0].pid);
    // The second refusal shows that it is in its retry loop.
    await until(() => grants().length >= 3);
  };

  test("a reconnecting forward keeps its port and entry, and close ends its tailcat", async () => {
    await add();
    await takeDown();
    const other = localPort(await add(undefined, "other-box"));
    expect(other).not.toBe(port);
    expect(await list()).toContain(`id=local-${port} worker=w-1`);
    expect(await list()).toContain(`id=local-${other} worker=w-2`);

    await call({ op: "remove", tunnel_id: `local-${other}` });
    access = granted;
    await until(() => running().length === 1);
    expect(running()[0].args).toContain(` tc-addr ${port}:${port} `);
    await registry.close();
    expect(running()).toEqual([]);
  });

  test("close ends a tailcat that is just restarting", async () => {
    await add();
    tailcat.setMode("mute");
    process.kill(tailcat.runs()[0].pid);
    await until(() => tailcat.runs().length === 2);
    await registry.close();
    expect(running()).toEqual([]);
  });

  test("the port of a removed forward is not given to another worker", async () => {
    await add();
    await call({ op: "remove", tunnel_id: `local-${port}` });
    expect(localPort(await add(undefined, "other-box"))).not.toBe(port);
    expect(localPort(await add())).toBe(port);
  });

  test("forwards that start at the same time get different ports", async () => {
    const ports = (await Promise.all([add(), add(undefined, "other-box")])).map(localPort);
    expect(new Set(ports).size).toBe(2);
    expect(ports).toContain(port);
  });

  test("a forward to the worker on this machine leaves the port to its service", async () => {
    workers = [worker({ kind: "personal", machine_id_hash: LOCAL_HASH })];
    expect(localPort(await add())).not.toBe(port);
    const service = Bun.listen({ hostname: "127.0.0.1", port, socket: { data() {} } });
    service.stop(true);
  });

  test("add and list show a forward as reconnecting until the worker answers again", async () => {
    await add();
    await takeDown();
    const state = `http://127.0.0.1:${port} (reconnecting, not usable now, last error: WORKER_OFFLINE: WORKER_OFFLINE text)`;
    expect((await add()).text).toStartWith("This tunnel exists already and is reconnecting: tb ");
    expect((await add()).text).toContain(state);
    expect(await list()).toContain(state);
    access = granted;
    await until(() => forwards.current.list()[0].forward.downReason === null);
    expect((await add()).text).toStartWith("Tunnel open: ");
    expect(await list()).toContain("(direct through tailcat");
  });
});

describe("parallel add calls for the same port", () => {
  test("share one start", async () => {
    const [first, second] = await Promise.all([add(), add()]);
    expect(second.text).toBe(first.text);
    expect(localPort(first)).toBe(port);
    expect(tailcat.runs()).toHaveLength(1);
  });

  test("do not cancel each other", async () => {
    const gate = Promise.withResolvers<void>();
    access = async () => (await gate.promise, granted());
    const controller = new AbortController();
    const cancelled = add(controller.signal).catch((error: Error) => error);
    const kept = add();
    await until(() => grants().length >= 1 && fake.requests.filter((request) => request.path === "/workers").length === 2);
    controller.abort();
    expect(await cancelled).toMatchObject({ name: "AbortError" });
    gate.resolve();
    expect(localPort(await kept)).toBe(port);
    expect(tailcat.runs()).toHaveLength(1);
  });
});

test.each([new DOMException("The operation timed out.", "TimeoutError"), new TypeError("Unable to connect")])("an orchestrator that does not answer is reported without a fallback: %p", async (error) => {
  const request = spyOn(fake.api, "openSshAccess").mockRejectedValue(error);
  await expect(add()).rejects.toThrow(error.message);
  expect(request).toHaveBeenCalledTimes(1);
  expect(fellBack()).toBe(false);
});

test("a session that ends while the worker is looked up starts no forward", async () => {
  const gate = Promise.withResolvers<void>();
  const lookup = spyOn(fake.api, "listWorkers").mockImplementation(async () => (await gate.promise, workers));
  const adding = add().catch((error: Error) => error);
  expect(lookup).toHaveBeenCalledTimes(1);
  await registry.close();
  gate.resolve();
  expect(await adding).toMatchObject({ name: "AbortError" });
  expect(tailcat.runs()).toEqual([]);
  expect(fellBack()).toBe(false);
});

test("OMP: the end of a session and a switch to another one end its forwards", async () => {
  const host = new FakeHost();
  // The extension finds tailcat through its own environment.
  const before = { PATH: process.env.PATH, HOME: process.env.HOME, FAKE_DIR: process.env.FAKE_DIR };
  Object.assign(process.env, tailcat.env);
  delete process.env.WH_API_KEY;
  try {
    registerExtension(host, { api: fake.api, localHash: null, env: { HOME: tailcat.env.HOME }, log: () => {} });
    const open = async (session: string) => {
      await host.tools.wh_dispatch.execute("c", { action: "tunnel", op: "add", worker: "w-1", remote_port: port, name: "tb" }, undefined, undefined, host.context(session));
      return tailcat.runs().at(-1)!.pid;
    };
    await host.handlers.session_start({}, host.context("A"));
    const first = await open("A");
    await host.handlers.session_switch({}, host.context("A"));
    expect(alive(first)).toBe(true);
    await host.handlers.session_switch({}, host.context("B"));
    expect(alive(first)).toBe(false);
    const second = await open("B");
    expect(second).not.toBe(first);
    await host.handlers.session_shutdown({}, host.context("B"));
    expect(alive(second)).toBe(false);
  } finally {
    for (const [key, value] of Object.entries(before)) value === undefined ? delete process.env[key] : (process.env[key] = value);
  }
});

test.each(["closed stdin", "SIGTERM", "SIGKILL"] as const)("MCP: %s ends the forwards", async (end) => {
  const child = Bun.spawn([process.execPath, join(import.meta.dir, "../src/mcp/main.ts"), "--client-key", "tunnel-test"], {
    env: { ...tailcat.env, WH_ORCHESTRATOR_URL: fake.baseUrl, WH_API_KEY: TEST_KEY },
    stdin: "pipe",
    stdout: "pipe",
    stderr: "ignore",
  });
  const send = (message: object) => {
    child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
    child.stdin.flush();
  };
  send({ id: 1, method: "initialize", params: { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "test", version: "1" } } });
  send({ method: "notifications/initialized" });
  send({ id: 2, method: "tools/call", params: { name: "wh_dispatch", arguments: { action: "tunnel", op: "add", worker: "w-1", remote_port: port, name: "tb" } } });
  let output = "";
  const decoder = new TextDecoder();
  for await (const chunk of child.stdout) if ((output += decoder.decode(chunk)).includes('"id":2')) break;
  expect(output).toContain(`http://127.0.0.1:${port}`);
  const [{ pid }] = tailcat.runs();
  expect(alive(pid)).toBe(true);
  if (end === "closed stdin") child.stdin.end();
  else child.kill(end);
  await child.exited;
  await until(() => !alive(pid));
});

describe("wh tunnel", () => {
  const start = (...args: string[]) =>
    Bun.spawn([process.execPath, join(import.meta.dir, "../src/cli/main.ts"), "tunnel", ...args], {
      env: { ...tailcat.env, WH_ORCHESTRATOR_URL: fake.baseUrl },
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
    });

  test.each(["SIGINT", "SIGTERM", "SIGHUP"] as const)("prints the URL and ends with %s", async (signal) => {
    const child = start("wh-gpu-box", String(port));
    const reader = child.stdout.getReader();
    expect(new TextDecoder().decode((await reader.read()).value)).toBe(`http://127.0.0.1:${port}\n`);
    expect(await read(port)).toBe(`port ${port}`);
    child.kill(signal);
    expect(await child.exited).toBe(0);
    expect(alive(tailcat.runs()[0].pid)).toBe(false);
    expect(await new Response(child.stderr).text()).toBe(`wh: port ${port} of gpu-box is open at this URL on this machine until Ctrl-C\n`);
  });

  test("ends with 1 and says what to do when the connection is lost", async () => {
    const child = start("w-1", String(port));
    const reader = child.stdout.getReader();
    await reader.read();
    access = refusal(401, "UNAUTHENTICATED");
    process.kill(tailcat.runs()[0].pid);
    expect(await child.exited).toBe(1);
    const stderr = await new Response(child.stderr).text();
    expect(stderr).toContain("wh: UNAUTHENTICATED: UNAUTHENTICATED text\nwh: the tunnel is closed.");
    expect(stderr).toContain(`run \`wh tunnel w-1 ${port}\` again`);
  });

  test.skipIf(!localMachineIdHash())("leaves the port to the service of a worker on this machine", async () => {
    workers = [worker({ kind: "personal", machine_id_hash: localMachineIdHash()! })];
    const child = start("w-1", String(port));
    const url = new TextDecoder().decode((await child.stdout.getReader().read()).value);
    expect(url).toMatch(/^http:\/\/127\.0\.0\.1:\d+\n$/);
    expect(url).not.toBe(`http://127.0.0.1:${port}\n`);
    child.kill();
    expect(await child.exited).toBe(0);
  });

  test("does not fall back to the orchestrator", async () => {
    access = refusal(503, "RELAY_NOT_CONFIGURED");
    const child = start("w-1", String(port));
    expect(await child.exited).toBe(1);
    expect(await new Response(child.stdout).text()).toBe("");
    expect(await new Response(child.stderr).text()).toMatch(/^wh: RELAY_NOT_CONFIGURED: [^\n]*\nwh: no tunnel was opened\. [^\n]*via=orchestrator\)\.\n$/);
    expect(fellBack()).toBe(false);
  });

  test.each(["w-1", "w-1 0", "w-1 65536", "w-1 80a", "w-1 80 81", "-h 80"])("rejects the arguments %p", async (args) => {
    const child = start(...args.split(" "));
    expect(await child.exited).toBe(2);
    expect(await new Response(child.stderr).text()).toStartWith("Usage:");
  });
});

/** Two real tailcat processes on this machine; the relay is a process of the test as well. */
test.skipIf(!Bun.which("tailcat") || process.platform !== "linux")(
  "real tailcat: forwards on loopback only and reconnects to a restarted listener",
  async () => {
    const root = mkdtempSync("/tmp/wh-real-");
    const relay = await startFakeRelay();
    const service = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: () => new Response("real") });
    const env = { ...process.env, HOME: root, TS_DEBUG_USE_DERP_HTTP: "1" };
    const serverEnv = { ...env, XDG_CONFIG_HOME: join(root, "server"), TAILCAT_ADDR_FILE: join(root, "address") };
    mkdirSync(serverEnv.XDG_CONFIG_HOME);
    expect(Bun.spawnSync(["tailcat", "genkey", "--key=listener"], { env: serverEnv }).exitCode).toBe(0);
    let listener: Bun.Subprocess | undefined;
    // Like the orchestrator: starts a listener for this key unless one is running.
    access = async (request) => {
      if (!listener || listener.signalCode) {
        rmSync(serverEnv.TAILCAT_ADDR_FILE, { force: true });
        const { client_key } = request.body as { client_key: string };
        listener = Bun.spawn(["tailcat", "serve", "--key=listener", `--allow=${client_key}`, `--derpmap-url=${relay.mapUrl}`, "no-auth-ssh,all", "--", "false"], {
          env: serverEnv,
          stdio: ["ignore", "ignore", "ignore"],
        });
        await until(() => existsSync(serverEnv.TAILCAT_ADDR_FILE) && readFileSync(serverEnv.TAILCAT_ADDR_FILE, "utf8").trim() !== "", 15_000);
      }
      return Response.json({ address: readFileSync(serverEnv.TAILCAT_ADDR_FILE, "utf8").trim(), derpmap_url: relay.mapUrl });
    };
    const forward = await startForward({ api: fake.api, worker: worker(), remotePort: service.port!, env, timing: { readyMs: 20_000, probeMs: 200, probeTimeoutMs: 1000, retryMs: 100 } });
    try {
      // The service holds this port here, so the forward uses another one.
      expect(forward.localPort).not.toBe(service.port!);
      expect(await (await fetch(forward.url)).text()).toBe("real");
      const hex = forward.localPort.toString(16).toUpperCase().padStart(4, "0");
      const sockets = ["tcp", "tcp6"].flatMap((file) => readFileSync(`/proc/net/${file}`, "utf8").split("\n"));
      expect(sockets.map((line) => line.trim().split(/\s+/)).filter((cells) => cells[3] === "0A" && cells[1].endsWith(`:${hex}`)).map((cells) => cells[1])).toEqual([`0100007F:${hex}`]);

      const first = listener!;
      first.kill("SIGKILL");
      await first.exited;
      let text = "";
      while (text !== "real") text = await fetch(forward.url, { signal: AbortSignal.timeout(500) }).then((response) => response.text(), () => Bun.sleep(100).then(() => ""));
      expect(listener).not.toBe(first);
    } finally {
      await forward.stop();
      listener?.kill("SIGKILL");
      await listener?.exited;
      service.stop(true);
      relay.stop();
      rmSync(root, { recursive: true, force: true });
    }
  },
  60_000,
);
