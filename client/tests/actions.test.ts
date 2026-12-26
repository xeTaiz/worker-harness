import { afterEach, describe, expect, test } from "bun:test";
import { WhApi } from "../src/api.ts";
import { createToolRegistry } from "../src/tools/actions.ts";
import { resolveWorker } from "../src/workers.ts";
import type { ToolRegistry } from "../src/extension/registry.ts";
import { board, job, lease, worker } from "./fixtures.ts";
import { sseResponse, startFakeApi, type FakeApi, type RecordedRequest } from "./fake-api.ts";

let fake: FakeApi | undefined;
afterEach(() => fake?.stop());

const json = (body: unknown, status = 200) => () => Response.json(body, { status });

interface Call {
  method: string;
  path: string;
  query?: Record<string, string>;
  body?: unknown;
  reply: (request: RecordedRequest) => Response;
}

interface Case {
  tool: "wh_read" | "wh_dispatch";
  params: Record<string, unknown>;
  calls: Call[];
  text?: RegExp;
}

const notebook = { id: "n-1", worker_id: "w-1", job_id: "j-9", remote_port: 2718, marimo_token: "mtok", state: "starting" };
const preview = {
  preview_id: "p-1", worker_id: "w-1", job_id: "j-1", from_position: 3, to_position: 1, revision: 3, expires_at: 60,
  impacts: [{ job_id: "j-2", owner: { username: "bob" }, delay_seconds: 600 }, { job_id: "j-1", owner: { username: "alice" }, delay_seconds: -1200 }],
};

const listWorkers: Call = { method: "GET", path: "/workers", reply: json([worker()]) };
const noContent = () => new Response(null, { status: 204 });
const previewCall: Call = { method: "POST", path: "/workers/w-1/queue/preview", body: { job_id: "j-1", to_position: 1 }, reply: json(preview) };

const CASES: Record<string, Case> = {
  "logs with tail": {
    tool: "wh_read",
    params: { action: "logs", job_id: "j-1", tail: 2 },
    calls: [{ method: "GET", path: "/jobs/j-1/logs", query: { tail: "2" }, reply: json({ lines: ["a", "b"], truncated: true, next_offset: 40 }) }],
    text: /^\(earlier lines truncated\)\na\nb\nnext_offset=40$/,
  },
  "logs with after": {
    tool: "wh_read",
    params: { action: "logs", job_id: "j-1", after: 0 },
    calls: [{ method: "GET", path: "/jobs/j-1/logs", query: { after: "0" }, reply: json({ lines: ["a"], truncated: true, next_offset: 2 }) }],
    text: /^\(more output follows, continue with after=2\)\na\nnext_offset=2$/,
  },
  "jobs list": {
    tool: "wh_read",
    params: { action: "jobs", worker: "GPU-Box", state: "running", limit: 5 },
    calls: [listWorkers, { method: "GET", path: "/jobs", query: { worker_id: "w-1", state: "running", limit: "5" }, reply: json([job({ state: "running" })]) }],
    text: /train id=j-1 running/,
  },
  "jobs detail": {
    tool: "wh_read",
    params: { action: "jobs", job_id: "j-1" },
    calls: [{ method: "GET", path: "/jobs/j-1", reply: json(job()) }],
    text: /command: python train.py/,
  },
  "workers overview": {
    tool: "wh_read",
    params: { action: "workers" },
    calls: [
      listWorkers,
      { method: "GET", path: "/storages", reply: json([{ id: "s-1", name: "data", description: "lab share", container_path: "/data/data", marker: ".wh-storage" }]) },
      { method: "GET", path: "/leases", reply: json([lease()]) },
    ],
    text: /gpu-box \[shared, group shared\][^]*data id=s-1[^]*eph id=l-1 reserved via local/,
  },
  "workers detail": {
    tool: "wh_read",
    params: { action: "workers", worker: "wh-shared-0a1b2c3d" },
    calls: [listWorkers, { method: "GET", path: "/workers/w-1/queue", reply: json(board()) }],
    text: /GPU 0 A100[^]*revision 3/,
  },
  run: {
    tool: "wh_dispatch",
    params: { action: "run", worker: "gpu-box", name: "train", command: "python train.py", gpu_count: 1, min_vram_gb: 40, min_ram_gb: 64, min_cpus: 8, cwd: "/code", expected_seconds: 600, submission_key: "k1" },
    calls: [
      listWorkers,
      {
        method: "POST",
        path: "/jobs",
        body: { worker_id: "w-1", name: "train", command: "python train.py", gpu_count: 1, min_vram_gb: 40, min_ram_gb: 64, min_cpus: 8, cwd: "/code", expected_seconds: 600, submission_key: "k1", recipient: "rcp-1" },
        reply: json(job(), 201),
      },
    ],
    text: /Submitted: train id=j-1 queued/,
  },
  "run on exact cards keeps their order and sends no gpu_count": {
    tool: "wh_dispatch",
    params: { action: "run", worker: "gpu-box", name: "train", command: "x", gpus: [1, 0], min_vram_gb: 40, min_ram_gb: 64, min_cpus: 7.5 },
    calls: [
      listWorkers,
      {
        method: "POST",
        path: "/jobs",
        body: { worker_id: "w-1", name: "train", command: "x", gpus: [1, 0], min_vram_gb: 40, min_ram_gb: 64, min_cpus: 7.5, recipient: "rcp-1" },
        reply: json(job({ gpu_count: 2, gpus: [1, 0], min_vram_gb: 40, min_ram_gb: 64, min_cpus: 7.5 }), 201),
      },
    ],
    text: /gpus=2 target=\[1,0\] needs vram>=40GB ram>=64GB cpus>=7\.5 /,
  },
  stop: {
    tool: "wh_dispatch",
    params: { action: "stop", job_id: "j-1", reason: "wrong config" },
    calls: [{ method: "POST", path: "/jobs/j-1/stop", body: { reason: "wrong config" }, reply: json(job({ state: "stopping" })) }],
    text: /stopping/,
  },
  "move edits fields": {
    tool: "wh_dispatch",
    params: { action: "move", job_id: "j-1", expected_seconds: 1200, priority: "high" },
    calls: [{ method: "PATCH", path: "/jobs/j-1", body: { expected_seconds: 1200, priority: "high" }, reply: json(job({ expected_seconds: 1200 })) }],
    text: /^Updated: train/,
  },
  "move retargets the job and edits the minimums before the preview": {
    tool: "wh_dispatch",
    params: { action: "move", job_id: "j-1", gpus: [1], min_ram_gb: 32, to_position: 1 },
    calls: [{ method: "PATCH", path: "/jobs/j-1", body: { gpus: [1], min_ram_gb: 32 }, reply: json(job({ gpus: [1], min_ram_gb: 32 })) }, previewCall],
    text: /^Updated: [^\n]*target=\[1\] needs ram>=32GB [^]*nothing moved yet/,
  },
  "move with an empty gpus list returns the job to any cards": {
    tool: "wh_dispatch",
    params: { action: "move", job_id: "j-1", gpus: [] },
    calls: [{ method: "PATCH", path: "/jobs/j-1", body: { gpus: null }, reply: json(job()) }],
    text: /^Updated: train/,
  },
  "move with to_position only previews": {
    tool: "wh_dispatch",
    // The preview body needs the full ID and the worker, which the job supplies for a short ID.
    params: { action: "move", job_id: "j-1-short", to_position: 1 },
    calls: [{ method: "GET", path: "/jobs/j-1-short", reply: json(job()) }, previewCall],
    text: /nothing moved yet[^]*from position 3 to 1[^]*job=j-2 by bob starts 10m later[^]*job=j-1 by alice starts 20m earlier/,
  },
  "move with confirm previews and commits": {
    tool: "wh_dispatch",
    params: { action: "move", job_id: "j-1", to_position: 1, confirm: true },
    calls: [
      { method: "GET", path: "/jobs/j-1", reply: json(job()) },
      previewCall,
      { method: "POST", path: "/workers/w-1/queue/commit", body: { preview_id: "p-1" }, reply: json(board({ revision: 4 })) },
    ],
    text: /^Moved: [^]*bob starts 10m later[^]*revision 4/,
  },
  "notebook list": {
    tool: "wh_dispatch",
    params: { action: "notebook", op: "list" },
    calls: [{ method: "GET", path: "/notebooks", reply: json([notebook]) }],
    text: /starting worker=w-1 remote_port=2718 [^\n]*marimo_token=mtok open with: `wh tunnel w-1 2718`\n[^]*\/\?access_token=<marimo_token>/,
  },
  "notebook list without a command for unknown ports and ended notebooks": {
    tool: "wh_dispatch",
    params: { action: "notebook", op: "list" },
    calls: [{ method: "GET", path: "/notebooks", reply: json([{ ...notebook, remote_port: null, state: "running" }, { ...notebook, id: "n-2", state: "stopped" }]) }],
    text: /^notebook id=n-1 running worker=w-1 remote_port=unknown job=j-9 marimo_token=mtok\nnotebook id=n-2 stopped worker=w-1 remote_port=2718 job=j-9 marimo_token=mtok$/,
  },
  "notebook list while a notebook is being created": {
    tool: "wh_dispatch",
    params: { action: "notebook", op: "list" },
    calls: [{ method: "GET", path: "/notebooks", reply: json([{ ...notebook, job_id: null, state: "starting" }]) }],
    text: /^notebook id=n-1 starting worker=w-1 remote_port=2718 job=none /,
  },
  "notebook start": {
    tool: "wh_dispatch",
    params: { action: "notebook", op: "start", worker: "gpu-box", cwd: "/code", notebook_path: "nb.py" },
    calls: [listWorkers, { method: "POST", path: "/notebooks", body: { worker_id: "w-1", cwd: "/code", notebook_path: "nb.py" }, reply: json(notebook, 201) }],
    text: /^Notebook started: notebook id=n-1 starting worker=gpu-box [^\n]*`wh tunnel gpu-box 2718`\n[^]*once the state is running/,
  },
  "notebook start quotes the worker name": {
    tool: "wh_dispatch",
    params: { action: "notebook", op: "start", worker: "w-1", cwd: "/code" },
    calls: [{ ...listWorkers, reply: json([worker({ name: "Ana's box" })]) }, { method: "POST", path: "/notebooks", reply: json(notebook, 201) }],
    text: /`wh tunnel 'Ana'\\''s box' 2718`/,
  },
  "notebook stop": { tool: "wh_dispatch", params: { action: "notebook", op: "stop", notebook_id: "n-1" }, calls: [{ method: "DELETE", path: "/notebooks/n-1", reply: noContent }], text: /n-1 stopped/ },
};

function registryFor(api: WhApi): ToolRegistry {
  return createToolRegistry(api, null);
}

/** For tests that never reach the network. */
const offlineApi = new WhApi({ connection: () => { throw new Error("no network in this test"); } });

test("every contract action except the slice-provided cluster_submit is registered", () => {
  const registry = registryFor(offlineApi);
  expect(registry.read.actionNames().sort()).toEqual(["jobs", "logs", "workers"]);
  expect(registry.dispatch.actionNames().sort()).toEqual(["move", "notebook", "run", "stop", "tunnel"]);
});

describe("action dispatch against the fake API", () => {
  for (const [name, c] of Object.entries(CASES)) {
    test(name, async () => {
      fake = startFakeApi(Object.fromEntries(c.calls.map((call) => [`${call.method} ${call.path}`, call.reply])));
      const result = await registryFor(fake.api).tool(c.tool)!.execute(c.params, { recipient: "rcp-1" });
      const seen = fake.requests.map((request) => `${request.method} ${request.path}`);
      expect(seen.sort()).toEqual(c.calls.map((call) => `${call.method} ${call.path}`).sort());
      for (const call of c.calls) {
        const request = fake.requests.find((r) => r.method === call.method && r.path === call.path)!;
        expect(request.query).toEqual(call.query ?? {});
        if (call.body !== undefined) expect(request.body).toEqual(call.body);
      }
      if (c.text) expect(result.text).toMatch(c.text);
    });
  }
});

describe("parameter validation happens before any request", () => {
  const cases: [string, Record<string, unknown>, RegExp][] = [
    ["missing action", {}, /requires an "action"/],
    ["unknown action", { action: "workers_prune" }, /Unknown wh_dispatch action/],
    ["missing required", { action: "run", worker: "w", name: "n" }, /missing required parameter command/],
    ["run without minimums", { action: "run", worker: "w", name: "n", command: "c" }, /missing min_ram_gb, min_cpus\. .*estimate for others who read the queue/],
    ["run on GPUs without minimums", { action: "run", worker: "w", name: "n", command: "c", gpu_count: 1, min_cpus: 1 }, /missing min_vram_gb, min_ram_gb\./],
    ["run on exact cards without min_vram_gb", { action: "run", worker: "w", name: "n", command: "c", gpus: [0], min_ram_gb: 1, min_cpus: 1 }, /missing min_vram_gb\./],
    ["CPU job with min_vram_gb", { action: "run", worker: "w", name: "n", command: "c", gpu_count: 0, min_vram_gb: 8, min_ram_gb: 1, min_cpus: 1 }, /min_vram_gb is only for jobs with GPUs/],
    ["run with an empty gpus list", { action: "run", worker: "w", name: "n", command: "c", gpus: [], min_ram_gb: 1, min_cpus: 1 }, /gpus must name at least one card/],
    ["minimum of zero", { action: "move", job_id: "j", min_cpus: 0 }, /min_cpus must be > 0/],
    ["parameter of another action", { action: "stop", job_id: "j", remote_port: 80 }, /unknown parameter remote_port/],
    ["wrong type", { action: "run", worker: "w", name: "n", command: "c", gpu_count: 1.5 }, /gpu_count must be an integer/],
    ["out of range", { action: "tunnel", op: "add", worker: "w", name: "n", remote_port: 70000 }, /remote_port must be <= 65535/],
    ["unknown op", { action: "tunnel", op: "ping" }, /op must be one of list, add, remove, start, stop/],
    ["missing op", { action: "tunnel" }, /missing required parameter op/],
    ["remove of an unknown tunnel", { action: "tunnel", op: "remove", tunnel_id: "t-1" }, /This session has no tunnel t-1\. Tunnel IDs have the form local-<port>/],
    ["tunnel op=start", { action: "tunnel", op: "start" }, /tunnel does not support op=start; expected one of list, add, remove/],
    ["tunnel op=stop", { action: "tunnel", op: "stop" }, /tunnel does not support op=stop/],
    ["notebook op=add", { action: "notebook", op: "add" }, /notebook does not support op=add; expected one of list, start, stop/],
    ["notebook op=remove", { action: "notebook", op: "remove" }, /notebook does not support op=remove/],
    ["tunnel add names every missing parameter", { action: "tunnel", op: "add", worker: "w" }, /tunnel op=add: missing required parameter remote_port, name/],
    ["tunnel remove without ID", { action: "tunnel", op: "remove" }, /missing required parameter tunnel_id/],
    ["notebook start without parameters", { action: "notebook", op: "start" }, /missing required parameter worker, cwd/],
    ["notebook stop without ID", { action: "notebook", op: "stop" }, /missing required parameter notebook_id/],
    ["parameter of another op", { action: "tunnel", op: "list", worker: "w" }, /tunnel op=list does not take worker/],
    ["move without a change", { action: "move", job_id: "j" }, /at least one of to_position, name, expected_seconds, priority, gpus, min_vram_gb, min_ram_gb, min_cpus/],
    ["confirm without to_position", { action: "move", job_id: "j", name: "n", confirm: true }, /confirm requires to_position/],
  ];
  for (const [name, params, message] of cases) {
    test(name, async () => {
      fake = startFakeApi({});
      await expect(registryFor(fake.api).dispatch.execute(params, {})).rejects.toThrow(message);
      expect(fake.requests).toHaveLength(0);
    });
  }

  test("logs with tail and after", async () => {
    await expect(registryFor(offlineApi).read.execute({ action: "logs", job_id: "j", tail: 1, after: 0 }, {})).rejects.toThrow("tail and after cannot be combined");
  });
  test("jobs with job_id and a filter", async () => {
    await expect(registryFor(offlineApi).read.execute({ action: "jobs", job_id: "j", state: "running" }, {})).rejects.toThrow("job_id cannot be combined with state");
  });
});

test("API errors propagate with the server's message", async () => {
  fake = startFakeApi({ "POST /jobs/j-1/stop": json({ detail: { code: "NOT_FOUND", message: "job not found" } }, 404) });
  await expect(registryFor(fake.api).dispatch.execute({ action: "stop", job_id: "j-1" }, {})).rejects.toThrow("job not found");
});

test("a failed move after an edit says that the edit was applied", async () => {
  fake = startFakeApi({
    "PATCH /jobs/j-1": json(job({ name: "new" })),
    "POST /workers/w-1/queue/preview": json({ detail: { code: "INVALID_POSITION", message: "to_position must be between 1 and 2" } }, 422),
  });
  await expect(registryFor(fake.api).dispatch.execute({ action: "move", job_id: "j-1", name: "new", to_position: 9 }, {})).rejects.toThrow(
    "fields were updated, but the move failed: to_position must be between 1 and 2",
  );
});

describe("logs with follow_seconds", () => {
  const streamOf = (count: number) => () => {
    const stream = sseResponse();
    stream.send(": keepalive\n\n");
    for (let n = 1; n <= count; n++) stream.send(`id: ${n * 8}\nevent: log\ndata: epoch ${n}\n\n`);
    stream.send("event: end\ndata: finished\n\n");
    stream.close();
    return stream.response;
  };

  test("streams until the job's stream ends", async () => {
    fake = startFakeApi({ "GET /jobs/j-1/logs/stream": streamOf(2) });
    const result = await registryFor(fake.api).read.execute({ action: "logs", job_id: "j-1", follow_seconds: 30 }, {});
    expect(result.text).toBe("epoch 1\nepoch 2\nnext_offset=16");
  });

  test("returns only the last tail lines", async () => {
    fake = startFakeApi({ "GET /jobs/j-1/logs/stream": streamOf(7) });
    const result = await registryFor(fake.api).read.execute({ action: "logs", job_id: "j-1", follow_seconds: 30, tail: 2 }, {});
    expect(result.text).toBe("(earlier lines truncated)\nepoch 6\nepoch 7\nnext_offset=56");
    expect(result.details).toEqual({ lines: ["epoch 6", "epoch 7"], truncated: true, next_offset: 56 });
  });

  test("more than 10000 lines since after point back to the original offset", async () => {
    fake = startFakeApi({ "GET /jobs/j-1/logs/stream": () => {
      const frames = Array.from({ length: 10001 }, (_, n) => `id: ${8 + (n + 1) * 2}\nevent: log\ndata: x\n\n`).join("");
      return new Response(`${frames}event: end\ndata: finished\n\n`, { headers: { "content-type": "text/event-stream" } });
    } });
    const result = await registryFor(fake.api).read.execute({ action: "logs", job_id: "j-1", follow_seconds: 30, after: 8 }, {});
    const lines = result.text.split("\n");
    expect(lines[0]).toBe("(earlier output dropped, read it with after=8 and without follow_seconds)");
    expect(lines).toHaveLength(10002);
    expect(lines.at(-1)).toBe("next_offset=20010");
  });

  test("starts at after and keeps that offset when nothing new arrives", async () => {
    fake = startFakeApi({ "GET /jobs/j-1/logs/stream": streamOf(0) });
    const result = await registryFor(fake.api).read.execute({ action: "logs", job_id: "j-1", follow_seconds: 30, after: 56 }, {});
    expect(fake.requests[0].query).toEqual({ after: "56" });
    expect(result.text).toBe("(no log lines)\nnext_offset=56");
  });
});

describe("resolveWorker", () => {
  const box = worker();
  const twin = worker({ id: "w-2", hostname: "wh-shared-ffffffff" });
  const other = worker({ id: "W-3", name: "KW60995", hostname: "wh-shared-11111111" });
  const api = { listWorkers: async () => [box, twin, other] };

  test("matches ID, name and hostname without regard to case", async () => {
    for (const ref of ["w-3", "kw60995", "WH-SHARED-11111111"]) expect((await resolveWorker(api, ref)).id).toBe("W-3");
  });

  test("an ambiguous name lists only the matching workers", async () => {
    const error = await resolveWorker(api, "GPU-box").catch((e: Error) => e.message);
    expect(error).toContain("ambiguous");
    expect(error).toContain("id=w-1");
    expect(error).toContain("id=w-2");
    expect(error).not.toContain("KW60995");
  });

  test("an unknown name lists the visible workers", async () => {
    await expect(resolveWorker(api, "nope")).rejects.toThrow(/Unknown worker "nope".*gpu-box.*KW60995/);
  });
});

test("/wh-usage prints the usage report", async () => {
  fake = startFakeApi({ "GET /usage": json({ per_user: [{ username: "alice", gpu_seconds: 10, cpu_job_seconds: 2 }], per_worker: [] }) });
  const [, command] = registryFor(fake.api).commands().find(([name]) => name === "wh-usage")!;
  expect(await command.handler("", {} as never)).toContain("username=alice gpu_seconds=10");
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
    expect(() => registry.addDispatchAction("run", {}, handler)).toThrow(/already registered/);
    expect(() => registry.addDispatchAction("x", { worker: { type: "integer" } }, handler)).toThrow(/declares integer/);
    registry.addCommand("cluster-add", async () => "");
    expect(() => registry.addCommand("cluster-add", async () => "")).toThrow(/already registered/);
  });
});
