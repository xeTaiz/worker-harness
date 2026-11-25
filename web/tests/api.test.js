import { describe, expect, test } from "bun:test";
import { ApiError, buildRequestInit, createApi, extractError, query } from "../lib/api.js";

describe("buildRequestInit", () => {
  test("mutations carry the CSRF token", () => {
    for (const method of ["post", "PUT", "PATCH", "DELETE"]) {
      expect(buildRequestInit(method, undefined, "tok").headers["X-CSRF-Token"]).toBe("tok");
    }
  });

  test("safe methods never carry the CSRF token", () => {
    for (const method of ["GET", "head", "OPTIONS"]) {
      expect(buildRequestInit(method, undefined, "tok").headers["X-CSRF-Token"]).toBeUndefined();
    }
  });

  test("public mutation without session sends no CSRF header", () => {
    expect(buildRequestInit("POST", {}, "").headers["X-CSRF-Token"]).toBeUndefined();
  });

  test("body is JSON with content type; no body means no content type", () => {
    const withBody = buildRequestInit("POST", { a: 1 }, "t");
    expect(withBody.body).toBe('{"a":1}');
    expect(withBody.headers["content-type"]).toBe("application/json");
    const without = buildRequestInit("POST", undefined, "t");
    expect(without.body).toBeUndefined();
    expect(without.headers["content-type"]).toBeUndefined();
  });

  test("same-origin credentials and no HTTP caching", () => {
    const init = buildRequestInit("GET", undefined, "");
    expect(init.credentials).toBe("same-origin");
    expect(init.cache).toBe("no-store");
  });
});

describe("extractError", () => {
  test("contract error shape", () => {
    expect(extractError(404, { detail: { code: "NOT_FOUND", message: "Job not found" } }))
      .toEqual({ code: "NOT_FOUND", message: "Job not found" });
  });

  test("FastAPI validation errors list fields without the body prefix", () => {
    const payload = { detail: [
      { loc: ["body", "remote_port"], msg: "Input should be less than 65536" },
      { loc: ["body"], msg: "Field required" },
    ] };
    expect(extractError(422, payload)).toEqual({
      code: "VALIDATION_ERROR",
      message: "remote_port: Input should be less than 65536; Field required",
    });
  });

  test("plain string detail", () => {
    expect(extractError(400, { detail: "bad" })).toEqual({ code: null, message: "bad" });
  });

  test("rate limit without body gets a readable message", () => {
    expect(extractError(429, null).code).toBe("RATE_LIMITED");
  });

  test("non-JSON body falls back to status line", () => {
    expect(extractError(502, null, "Bad Gateway")).toEqual({ code: null, message: "502 Bad Gateway" });
  });

  test("detail object without message is not trusted", () => {
    expect(extractError(500, { detail: { code: "X" } }, "Internal Server Error").message).toBe("500 Internal Server Error");
  });
});

function fakeFetch(responses) {
  const calls = [];
  const impl = async (url, init) => {
    calls.push({ url, init });
    const next = responses.shift();
    return {
      ok: next.status >= 200 && next.status < 300,
      status: next.status,
      statusText: next.statusText ?? "",
      json: async () => {
        if (next.body === undefined) throw new SyntaxError("no json");
        return next.body;
      },
    };
  };
  return { impl, calls };
}

describe("createApi", () => {
  test("prefixes the API base and attaches the current CSRF token", async () => {
    const session = { csrfToken: "first" };
    const { impl, calls } = fakeFetch([{ status: 200, body: { ok: 1 } }, { status: 204 }]);
    const api = createApi({ fetchImpl: impl, session });
    expect(await api("/jobs", { method: "POST", body: { name: "x" } })).toEqual({ ok: 1 });
    session.csrfToken = "rotated";
    expect(await api("/jobs/1", { method: "DELETE" })).toBeNull();
    expect(calls.map((call) => call.url)).toEqual(["/api/v1/jobs", "/api/v1/jobs/1"]);
    expect(calls[0].init.headers["X-CSRF-Token"]).toBe("first");
    expect(calls[1].init.headers["X-CSRF-Token"]).toBe("rotated");
  });

  test("errors become ApiError and 401 signals sign-out", async () => {
    let signedOut = 0;
    const { impl } = fakeFetch([
      { status: 401, body: { detail: { code: "UNAUTHENTICATED", message: "Sign in" } } },
      { status: 404, body: { detail: { code: "NOT_FOUND", message: "Not found" } } },
    ]);
    const api = createApi({ fetchImpl: impl, session: { csrfToken: "" }, onUnauthorized: () => { signedOut += 1; } });
    const first = await api("/auth/me").catch((error) => error);
    expect(first).toBeInstanceOf(ApiError);
    expect(first.status).toBe(401);
    expect(first.code).toBe("UNAUTHENTICATED");
    const second = await api("/jobs/x").catch((error) => error);
    expect(second.message).toBe("Not found");
    expect(signedOut).toBe(1);
  });
});

describe("query", () => {
  test("drops empty values and encodes the rest", () => {
    expect(query({ worker_id: "a b", state: "", limit: 0, all: null })).toBe("?worker_id=a+b&limit=0");
    expect(query({})).toBe("");
  });
});
