import { afterEach, describe, expect, test } from "bun:test";
import { WhApi } from "../src/api.ts";
import { createToolRegistry } from "../src/tools/actions.ts";
import type { ToolRegistry } from "../src/extension/registry.ts";
import { board, job, lease, worker } from "./fixtures.ts";
import { sseResponse, startFakeApi, type FakeApi, type RecordedRequest } from "./fake-api.ts";

let fake: FakeApi | undefined;
afterEach(() => fake?.stop());

const json = (body: unknown, status = 200) => () => Response.json(body, { status });

interface Case {
  tool: "wh_read" | "wh_dispatch";
  params: Record<string, unknown>;
  method: string;
  path: string;
  query?: Record<string, string>;
  body?: unknown;
  reply: (request: RecordedRequest) => Response;
  text?: RegExp;
}

const tunnel = { id: "t-1", worker_id: "w-1", remote_port: 8080, name: "tb", origin: "https://0123456789ab.t.example", created_at: 1 };
const notebook = { id: "n-1", worker_id: "w-1", job_id: "j-9", tunnel_id: "t-9", origin: "https://abcdef012345.t.example", marimo_token: "mtok", state: "starting" };
const installToken = { token: "tok", command: "curl -fsSL https://o/install/tok | bash", expires_at: 2, kind: "ephemeral", group_id: "g" };

const CASES: Record<string, Case> = {
  list_workers: { tool: "wh_read", params: {}, method: "GET", path: "/workers", reply: json([worker()]), text: /gpu-box \[shared, group shared\]/ },
  get_worker: { tool: "wh_read", params: { worker_id: "w-1" }, method: "GET", path: "/workers/w-1", reply: json(worker()), text: /GPU 0 A100/ },
  list_storages: {
    tool: "wh_read",
    params: {},
    method: "GET",
    path: "/storages",
    reply: json([{ id: "s-1", name: "data", description: "lab share", container_path: "/data/data", marker: ".wh-storage" }]),
    text: /data id=s-1/,
  },
  list_jobs: {
    tool: "wh_read",
    params: { worker_id: "w-1", state: "running", limit: 5 },
    method: "GET",
    path: "/jobs",
    query: { worker_id: "w-1", state: "running", limit: "5" },
    reply: json([job({ state: "running" })]),
    text: /train id=j-1 running/,
  },
  get_job: { tool: "wh_read", params: { job_id: "j-1" }, method: "GET", path: "/jobs/j-1", reply: json(job()), text: /command: python train.py/ },
  get_job_logs: {
    tool: "wh_read",
    params: { job_id: "j-1", tail: 2 },
    method: "GET",
    path: "/jobs/j-1/logs",
    query: { tail: "2" },
    reply: json({ lines: ["a", "b"], truncated: true }),
    text: /truncated\)\na\nb/,
  },
  get_queue: { tool: "wh_read", params: { worker_id: "w-1" }, method: "GET", path: "/workers/w-1/queue", reply: json(board()), text: /revision 3/ },
  list_leases: { tool: "wh_read", params: {}, method: "GET", path: "/leases", reply: json([lease()]), text: /eph id=l-1 reserved via local/ },
  list_tunnels: { tool: "wh_read", params: {}, method: "GET", path: "/tunnels", reply: json([tunnel]), text: /tb id=t-1/ },
  list_notebooks: { tool: "wh_read", params: {}, method: "GET", path: "/notebooks", reply: json([notebook]), text: /origin=https:\/\/abcdef012345\.t\.example marimo_token=mtok/ },
  get_usage: {
    tool: "wh_read",
    params: {},
    method: "GET",
    path: "/usage",
    reply: json({ per_user: [{ username: "alice", gpu_seconds: 10, cpu_job_seconds: 2 }], per_worker: [] }),
    text: /username=alice gpu_seconds=10/,
  },
  run_job: {
    tool: "wh_dispatch",
    params: { worker_id: "w-1", name: "train", command: "python train.py", gpu_count: 1, cwd: "/code", expected_seconds: 600, submission_key: "k1" },
    method: "POST",
    path: "/jobs",
    body: { worker_id: "w-1", name: "train", command: "python train.py", gpu_count: 1, cwd: "/code", expected_seconds: 600, submission_key: "k1", recipient: "rcp-1" },
    reply: json(job(), 201),
    text: /Submitted: train id=j-1 queued/,
  },
  stop_job: {
    tool: "wh_dispatch",
    params: { job_id: "j-1", reason: "wrong config" },
    method: "POST",
    path: "/jobs/j-1/stop",
    body: { reason: "wrong config" },
    reply: json(job({ state: "stopping" })),
    text: /stopping/,
  },
  update_job: {
    tool: "wh_dispatch",
    params: { job_id: "j-1", expected_seconds: 1200, priority: "high" },
    method: "PATCH",
    path: "/jobs/j-1",
    body: { expected_seconds: 1200, priority: "high" },
    reply: json(job({ expected_seconds: 1200 })),
  },
  preview_queue_move: {
    tool: "wh_dispatch",
    params: { worker_id: "w-1", job_id: "j-2", to_position: 1 },
    method: "POST",
    path: "/workers/w-1/queue/preview",
    body: { job_id: "j-2", to_position: 1 },
    reply: json({ preview_id: "p-1", impacts: [] }),
    text: /Preview p-1/,
  },
  commit_queue_move: {
    tool: "wh_dispatch",
    params: { worker_id: "w-1", preview_id: "p-1" },
    method: "POST",
    path: "/workers/w-1/queue/commit",
    body: { preview_id: "p-1" },
    reply: json(board({ revision: 4 })),
    text: /revision 4/,
  },
  add_tunnel: {
    tool: "wh_dispatch",
    params: { worker_id: "w-1", remote_port: 8080, name: "tb" },
    method: "POST",
    path: "/tunnels",
    body: { worker_id: "w-1", remote_port: 8080, name: "tb" },
    reply: json(tunnel, 201),
    text: /→ https:\/\/0123456789ab\.t\.example \(agents: send Authorization: Bearer/,
  },
  remove_tunnel: { tool: "wh_dispatch", params: { tunnel_id: "t-1" }, method: "DELETE", path: "/tunnels/t-1", reply: () => new Response(null, { status: 204 }), text: /t-1 removed/ },
  open_tunnel: {
    tool: "wh_dispatch",
    params: { tunnel_id: "t-1" },
    method: "POST",
    path: "/tunnels/t-1/ticket",
    reply: json({ url: "https://0123456789ab.t.example/__wh/auth?ticket=tk", expires_at: 60 }),
    text: /within 60 s \(one-time\): https:\/\/0123456789ab\.t\.example\/__wh\/auth\?ticket=tk/,
  },
  start_notebook: {
    tool: "wh_dispatch",
    params: { worker_id: "w-1", cwd: "/code", notebook_path: "nb.py" },
    method: "POST",
    path: "/notebooks",
    body: { worker_id: "w-1", cwd: "/code", notebook_path: "nb.py" },
    reply: json(notebook, 201),
    text: /marimo_token=mtok/,
  },
  stop_notebook: { tool: "wh_dispatch", params: { notebook_id: "n-1" }, method: "DELETE", path: "/notebooks/n-1", reply: () => new Response(null, { status: 204 }), text: /n-1 stopped/ },
  create_lease_install: {
    tool: "wh_dispatch",
    params: { kind: "ephemeral", name: "eph", gpu_count: 1, walltime_seconds: 7200, ttl_seconds: 600 },
    method: "POST",
    path: "/workers/personal/install-tokens",
    body: { kind: "ephemeral", ttl_seconds: 600, lease: { name: "eph", launcher: "local", gpu_count: 1, walltime_seconds: 7200 } },
    reply: json(installToken),
    text: /curl -fsSL https:\/\/o\/install\/tok \| bash/,
  },
};

function registryFor(api: WhApi): ToolRegistry {
  return createToolRegistry(api, null);
}

/** For tests that never reach the network. */
const offlineApi = new WhApi({ connection: () => { throw new Error("no network in this test"); } });

test("every contract action except the slice-provided cluster_submit is registered", () => {
  const registry = registryFor(offlineApi);
  expect(registry.read.actionNames().sort()).toEqual(
    ["list_workers", "get_worker", "list_storages", "list_jobs", "get_job", "get_job_logs", "get_queue", "list_leases", "list_tunnels", "list_notebooks", "get_usage"].sort(),
  );
  expect(registry.dispatch.actionNames().sort()).toEqual(
    ["run_job", "set_pool", "stop_job", "update_job", "preview_queue_move", "commit_queue_move", "add_tunnel", "remove_tunnel", "open_tunnel", "start_notebook", "stop_notebook", "create_lease_install"].sort(),
  );

});

describe("action dispatch against the fake API", () => {
  for (const [action, c] of Object.entries(CASES)) {
    test(action, async () => {
      fake = startFakeApi({ [`${c.method} ${c.path}`]: c.reply });
      const tool = registryFor(fake.api).tool(c.tool)!;
      const result = await tool.execute({ action, ...c.params }, { recipient: "rcp-1" });
      expect(fake.requests).toHaveLength(1);
      const [request] = fake.requests;
      expect(`${request.method} ${request.path}`).toBe(`${c.method} ${c.path}`);
      expect(request.query).toEqual(c.query ?? {});
      if (c.body !== undefined) expect(request.body).toEqual(c.body);
      if (c.text) expect(result.text).toMatch(c.text);
    });
  }
});

describe("parameter validation happens before any request", () => {
  const cases: [string, Record<string, unknown>, RegExp][] = [
    ["missing action", {}, /requires an "action"/],
    ["unknown action", { action: "workers_prune" }, /Unknown wh_dispatch action/],
    ["missing required", { action: "run_job", worker_id: "w", name: "n" }, /missing required parameter command/],
    ["parameter of another action", { action: "stop_job", job_id: "j", remote_port: 80 }, /unknown parameter remote_port/],
    ["wrong type", { action: "run_job", worker_id: "w", name: "n", command: "c", gpu_count: 1.5 }, /gpu_count must be an integer/],
    ["out of range", { action: "add_tunnel", worker_id: "w", name: "n", remote_port: 70000 }, /remote_port must be <= 65535/],
    ["enum", { action: "create_lease_install", kind: "forever" }, /kind must be one of/],
    ["persistent installer with lease fields", { action: "create_lease_install", kind: "persistent", walltime_seconds: 600 }, /does not take lease parameters/],
    ["ephemeral installer without walltime", { action: "create_lease_install", kind: "ephemeral", name: "e" }, /walltime_seconds/],
  ];
  for (const [name, params, message] of cases) {
    test(name, async () => {
      fake = startFakeApi({});
      await expect(registryFor(fake.api).dispatch.execute(params, {})).rejects.toThrow(message);
      expect(fake.requests).toHaveLength(0);
    });
  }
});

test("API errors propagate with the server's message", async () => {
  fake = startFakeApi({ "POST /jobs/j-1/stop": json({ detail: { code: "NOT_FOUND", message: "job not found" } }, 404) });
  await expect(registryFor(fake.api).dispatch.execute({ action: "stop_job", job_id: "j-1" }, {})).rejects.toThrow("job not found");
});

test("get_job_logs with follow_seconds streams until the job's stream ends", async () => {
  fake = startFakeApi({
    "GET /jobs/j-1/logs/stream": () => {
      const stream = sseResponse();
      stream.send(": keepalive\n\nid: 8\nevent: log\ndata: epoch 1\n\nid: 16\nevent: log\ndata: epoch 2\n\nevent: end\ndata: finished\n\n");
      stream.close();
      return stream.response;
    },
  });
  const result = await registryFor(fake.api).read.execute({ action: "get_job_logs", job_id: "j-1", follow_seconds: 30 }, {});
  expect(result.text).toBe("epoch 1\nepoch 2");
});

test("get_job_logs with follow_seconds returns only the last tail lines", async () => {
  fake = startFakeApi({
    "GET /jobs/j-1/logs/stream": () => {
      const stream = sseResponse();
      for (let n = 1; n <= 7; n++) stream.send(`id: ${n * 8}\nevent: log\ndata: epoch ${n}\n\n`);
      stream.send("event: end\ndata: finished\n\n");
      stream.close();
      return stream.response;
    },
  });
  const result = await registryFor(fake.api).read.execute({ action: "get_job_logs", job_id: "j-1", follow_seconds: 30, tail: 2 }, {});
  expect(result.text).toBe("(earlier lines truncated)\nepoch 6\nepoch 7");
  expect(result.details).toEqual({ lines: ["epoch 6", "epoch 7"], streamed: true });
});

test("remote path parameters opt out of omp's local path handling", () => {
  const { properties } = registryFor(offlineApi).dispatch.schema();
  expect(properties.cwd["x-omp-path"]).toBe(false);
  expect(properties.notebook_path["x-omp-path"]).toBe(false);
});

describe("registry hook for other client slices", () => {
  test("a slice action is exposed in the schema and receives only its validated parameters", async () => {
    const registry = registryFor(offlineApi);
    const seen: unknown[] = [];
    registry.addDispatchAction(
      "cluster_submit",
      { profile: { type: "string" }, walltime_seconds: { type: "integer", minimum: 60 } },
      async (params, context) => {
        seen.push([params, context.recipient]);
        return { text: "submitted" };
      },
      "Submit an ephemeral Slurm worker",
    );
    expect(registry.dispatch.schema().properties.action.enum).toContain("cluster_submit");
    expect(registry.dispatch.description()).toContain("- cluster_submit: Submit an ephemeral Slurm worker");
    await registry.dispatch.execute({ action: "cluster_submit", profile: "hpc", walltime_seconds: 600 }, { recipient: "r" });
    expect(seen).toEqual([[{ profile: "hpc", walltime_seconds: 600 }, "r"]]);
    await expect(registry.dispatch.execute({ action: "cluster_submit", walltime_seconds: 5 }, {})).rejects.toThrow(/>= 60/);
  });

  test("conflicting registrations are rejected", () => {
    const registry = registryFor(offlineApi);
    const handler = async () => ({ text: "" });
    expect(() => registry.addDispatchAction("run_job", {}, handler)).toThrow(/already registered/);
    expect(() => registry.addDispatchAction("x", { worker_id: { type: "integer" } }, handler)).toThrow(/declares integer/);
    registry.addCommand("cluster-add", async () => "");
    expect(() => registry.addCommand("cluster-add", async () => "")).toThrow(/already registered/);
  });
});
