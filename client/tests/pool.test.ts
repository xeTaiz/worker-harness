import { describe, expect, test } from "bun:test";
import { WhApi } from "../src/api.ts";
import { formatEvent } from "../src/notifications.ts";
import { createToolRegistry } from "../src/tools/actions.ts";
import { formatJob, formatWorkerLine } from "../src/tools/format.ts";
import type { JobView, WorkerView } from "../src/types.ts";

function makePoolWorker(overrides: Partial<WorkerView> = {}): WorkerView {
  return {
    id: "pool-1",
    name: "box-pool",
    hostname: "wh-pool-12345678",
    kind: "pool",
    group: { id: "g1", name: "personal-alice", kind: "personal" },
    status: "online",
    health_reasons: [],
    machine_id_hash: "abc123",
    gpus: [{
      index: 0, uuid: "GPU-1", name: "RTX 4090",
      memory_total_mb: 24576, memory_used_mb: 100, utilization_percent: 0,
      busy: false, allocated_job_id: null, usable: true,
    }],
    cpu: { cores: 16, load1: 0.5, used_percent: 5 },
    ram: { total_gb: 64, used_gb: 8 },
    storages: [{
      storage_id: "s1", name: "datasets", path: "/data/datasets",
      write_verified_at: null, path_ok: true, path_error: null,
    }],
    missing_storages: [],
    lease: null,
    pool_enabled: true,
    owner_active: false,
    owner_active_reason: null,
    memory_limit_mb: 32768,
    last_heartbeat: 1700000000,
    ...overrides,
  };
}

describe("pool worker formatting and actions", () => {
  test("formatWorkerLine includes pool status, ram limit, storages, and this machine", () => {
    const line = formatWorkerLine(makePoolWorker({ owner_active: true }), "abc123");
    expect(line).toContain("this machine");
    expect(line).toContain("pool=on");
    expect(line).toContain("owner_active");
    expect(line).toContain("ram_limit=32GB");
    expect(line).toContain("storages=datasets");
  });

  test("formatJob shows preemptible tag and failure_reason", () => {
    const job: JobView = {
      id: "j1", worker_id: "pool-1", owner: { id: "u1", username: "bob" },
      name: "train", command: "python train.py", cwd: "/data/datasets",
      gpu_count: 1, gpu_indices: [0], state: "failed", queue_position: null,
      priority: "normal", expected_seconds: null, submission_key: null,
      created_at: 1, started_at: 2, finished_at: 3, exit_code: null,
      stop_reason: null, preemptible: true, storages: ["datasets"],
      failure_reason: "oom: guest memory limit 32768 MiB exceeded", lease_id: null,
    };
    const text = formatJob(job);
    expect(text).toContain("[preemptible]");
    expect(text).toContain("failure_reason=oom: guest memory limit 32768 MiB exceeded");
  });

  test("formatEvent formats job_preempting and preempted job_stopped", () => {
    const pre = formatEvent({
      sequence: 10, type: "job_preempting", worker_id: "pool-1", job_id: "j1",
      lease_id: null, recipient: "r1", created_at: 100,
      details: { job_name: "train", grace_seconds: 60, reason: "owner_job_queued" },
    });
    expect(pre.content).toContain("job_name=train");
    expect(pre.content).toContain("grace_seconds=60");
    expect(pre.content).toContain("60 s to checkpoint");

    const stopped = formatEvent({
      sequence: 11, type: "job_stopped", worker_id: "pool-1", job_id: "j1",
      lease_id: null, recipient: "r1", created_at: 160,
      details: { job_name: "train", stop_reason: "preempted" },
    });
    expect(stopped.content).toContain("stop_reason=preempted");
    expect(stopped.content).toContain("Preempted after checkpoint grace");
  });

  test("set_pool action and /wh-pool command toggle local pool worker", async () => {
    const calls: Array<{ method: string; url: string; body: unknown }> = [];
    const pool = makePoolWorker();
    const api = new WhApi({
      connection: () => ({ baseUrl: "https://wh.test", apiKey: "whk_test" }),
      fetch: async (input, init) => {
        const method = init.method ?? "GET";
        const body = init.body ? JSON.parse(String(init.body)) : undefined;
        calls.push({ method, url: input, body });
        if (method === "GET" && input.endsWith("/workers")) {
          return new Response(JSON.stringify([pool]), { status: 200 });
        }
        if (method === "PATCH" && input.endsWith("/workers/pool-1/pool")) {
          return new Response(JSON.stringify(makePoolWorker({ pool_enabled: body.enabled })), { status: 200 });
        }
        throw new Error(`unexpected ${method} ${input}`);
      },
    });
    const registry = createToolRegistry(api, "abc123");
    const dispatchTool = registry.tool("wh_dispatch")!;
    const res = await dispatchTool.execute({ action: "set_pool", enabled: false }, { recipient: "r1" });
    expect(res.text).toContain("Pool disabled");
    expect(res.text).toContain("pool=off");
    expect(calls[1]).toEqual({ method: "PATCH", url: "https://wh.test/api/v1/workers/pool-1/pool", body: { enabled: false } });

    const [, cmd] = registry.commands().find(([name]) => name === "wh-pool")!;
    const cmdOut = await cmd.handler("on", {} as never);
    expect(cmdOut).toContain("Pool on");
    expect(cmdOut).toContain("pool=on");
  });
});
