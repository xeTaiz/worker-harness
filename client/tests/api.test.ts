import { afterEach, describe, expect, test } from "bun:test";
import { WhApi, WhApiError } from "../src/api.ts";
import { ConfigError } from "../src/config.ts";
import { startFakeApi, type FakeApi } from "./fake-api.ts";

let fake: FakeApi | undefined;
afterEach(() => fake?.stop());

async function failure(promise: Promise<unknown>): Promise<WhApiError> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof WhApiError) return error;
    throw error;
  }
  throw new Error("expected the request to fail");
}

describe("error mapping", () => {
  test("structured {detail:{code,message}} becomes status, code and message", async () => {
    fake = startFakeApi({ "GET /jobs/x": () => Response.json({ detail: { code: "NOT_FOUND", message: "job not found" } }, { status: 404 }) });
    const error = await failure(fake.api.getJob("x"));
    expect([error.status, error.code, error.message]).toEqual([404, "NOT_FOUND", "job not found"]);
  });

  test("FastAPI 422 validation lists the failing fields", async () => {
    fake = startFakeApi({
      "POST /jobs": () =>
        Response.json({ detail: [{ loc: ["body", "command"], msg: "Field required", type: "missing" }] }, { status: 422 }),
    });
    const error = await failure(fake.api.createJob({ worker_id: "w", name: "n", command: "" }));
    expect(error.code).toBe("VALIDATION_ERROR");
    expect(error.message).toContain("command: Field required");
  });

  test("unstructured bodies keep the status and a snippet", async () => {
    fake = startFakeApi({ "GET /usage": () => new Response("upstream exploded", { status: 502 }) });
    const error = await failure(fake.api.getUsage());
    expect([error.status, error.code]).toEqual([502, "HTTP_502"]);
    expect(error.message).toContain("upstream exploded");
  });

  test("an invalid bearer surfaces as 401 without retrying", async () => {
    fake = startFakeApi({ "GET /workers": () => Response.json([]) });
    const api = new WhApi({ connection: () => ({ baseUrl: fake!.baseUrl, apiKey: "whk_wrong" }) });
    expect((await failure(api.listWorkers())).status).toBe(401);
    expect(fake.requests).toHaveLength(1);
  });

  test("an unconfigured client fails before any request", async () => {
    const api = new WhApi({ connection: () => { throw new ConfigError("No Worker Harness API key configured."); } });
    expect(api.listWorkers()).rejects.toThrow(ConfigError);
    await expect(api.listWorkers()).rejects.toThrow(ConfigError);
  });
});

test("requests carry the bearer key and JSON body under /api/v1", async () => {
  fake = startFakeApi({ "PATCH /leases/l1": (request) => Response.json({ id: "l1", echoed: request.body }) });
  await fake.api.patchLease("l1", { state: "pending", scheduler_job_id: "42", observed_at: 1.5 });
  const [request] = fake.requests;
  expect(request.method).toBe("PATCH");
  expect(request.headers.get("content-type")).toBe("application/json");
  expect(request.body).toEqual({ state: "pending", scheduler_job_id: "42", observed_at: 1.5 });
});

test("204 responses resolve without a body", async () => {
  fake = startFakeApi({ "DELETE /notebooks/n1": () => new Response(null, { status: 204 }) });
  expect(await fake.api.deleteNotebook("n1")).toBeUndefined();
});
