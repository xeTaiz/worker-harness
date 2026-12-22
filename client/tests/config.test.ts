import { describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ConfigError, resolveApiKey, resolveBaseUrl } from "../src/config.ts";

const KEY_A = `whk_${"a".repeat(43)}`;
const KEY_B = `whk_${"b".repeat(43)}`;
const KEY_C = `whk_${"c".repeat(43)}`;

function home(files: Record<string, string> = {}, secrets: Record<string, string> = {}): string {
  const dir = mkdtempSync(join(tmpdir(), "wh-config-"));
  mkdirSync(join(dir, ".config", "worker-harness"), { recursive: true });
  for (const [name, content] of Object.entries(files)) writeFileSync(join(dir, ".config", "worker-harness", name), content);
  if (Object.keys(secrets).length > 0) {
    mkdirSync(join(dir, ".config", "agent-secrets"), { recursive: true });
    for (const [name, content] of Object.entries(secrets)) writeFileSync(join(dir, ".config", "agent-secrets", name), content);
  }
  return dir;
}

function keyFile(content: string): string {
  const path = join(mkdtempSync(join(tmpdir(), "wh-keyfile-")), "key");
  writeFileSync(path, content);
  return path;
}

function customSecretsDir(files: Record<string, string>): string {
  const dir = mkdtempSync(join(tmpdir(), "wh-secrets-"));
  for (const [name, content] of Object.entries(files)) writeFileSync(join(dir, name), content);
  return dir;
}

describe("API key precedence", () => {
  test("WH_API_KEY wins over WH_API_KEY_FILE and agent-secrets", () => {
    expect(
      resolveApiKey({ HOME: home({}, { "worker-harness.api-key": KEY_C }), WH_API_KEY: KEY_A, WH_API_KEY_FILE: keyFile(KEY_B) }),
    ).toBe(KEY_A);
  });

  test("WH_API_KEY_FILE wins over AGENT_SECRETS_DIR and default path and is trimmed", () => {
    expect(
      resolveApiKey({
        HOME: home({}, { "worker-harness.api-key": KEY_C }),
        AGENT_SECRETS_DIR: customSecretsDir({ "worker-harness.api-key": KEY_C }),
        WH_API_KEY_FILE: keyFile(`${KEY_B}\n`),
      }),
    ).toBe(KEY_B);
  });

  test("AGENT_SECRETS_DIR overrides ~/.config/agent-secrets", () => {
    expect(
      resolveApiKey({
        HOME: home({}, { "worker-harness.api-key": KEY_C }),
        AGENT_SECRETS_DIR: customSecretsDir({ "worker-harness.api-key": `  ${KEY_B}\n` }),
      }),
    ).toBe(KEY_B);
  });

  test("falls back to ~/.config/agent-secrets/worker-harness.api-key", () => {
    expect(resolveApiKey({ HOME: home({}, { "worker-harness.api-key": `  ${KEY_C}\n` }) })).toBe(KEY_C);
  });
});

describe("API key fails closed", () => {
  test("no source at all names every way to configure one", () => {
    expect(() => resolveApiKey({ HOME: home() })).toThrow(/WH_API_KEY.*WH_API_KEY_FILE.*worker-harness\.api-key/s);
  });

  test("an empty WH_API_KEY does not fall through to the file", () => {
    expect(() => resolveApiKey({ HOME: home({}, { "worker-harness.api-key": KEY_C }), WH_API_KEY: "  " })).toThrow(ConfigError);
  });

  test("a WH_API_KEY_FILE pointing nowhere does not fall through to the file", () => {
    expect(() => resolveApiKey({ HOME: home({}, { "worker-harness.api-key": KEY_C }), WH_API_KEY_FILE: "/nonexistent/wh-key" })).toThrow(
      /does not exist/,
    );
  });

  test("a malformed key is rejected", () => {
    expect(() => resolveApiKey({ HOME: home(), WH_API_KEY: "not-a-key" })).toThrow(/malformed/);
    expect(() => resolveApiKey({ HOME: home(), WH_API_KEY: `${KEY_A} ${KEY_B}` })).toThrow(/malformed/);
  });
});

describe("orchestrator URL", () => {
  test("WH_ORCHESTRATOR_URL wins over config.json and loses its trailing slash", () => {
    const dir = home({ "config.json": JSON.stringify({ orchestrator_url: "https://file.example" }) });
    expect(resolveBaseUrl({ HOME: dir, WH_ORCHESTRATOR_URL: "https://env.example/" })).toBe("https://env.example");
  });

  test("config.json orchestrator_url is used when the env is unset", () => {
    expect(resolveBaseUrl({ HOME: home({ "config.json": JSON.stringify({ orchestrator_url: "https://file.example/wh" }) }) })).toBe(
      "https://file.example/wh",
    );
  });

  test("missing, malformed and non-http configurations fail with actionable errors", () => {
    expect(() => resolveBaseUrl({ HOME: home() })).toThrow(/WH_ORCHESTRATOR_URL/);
    expect(() => resolveBaseUrl({ HOME: home({ "config.json": "{" }) })).toThrow(/not valid JSON/);
    expect(() => resolveBaseUrl({ HOME: home({ "config.json": JSON.stringify({ orchestrator_url: 5 }) }) })).toThrow(/must be a string/);
    expect(() => resolveBaseUrl({ HOME: home(), WH_ORCHESTRATOR_URL: "ftp://x" })).toThrow(/http or https/);
    expect(() => resolveBaseUrl({ HOME: home(), WH_ORCHESTRATOR_URL: "not a url" })).toThrow(/not a valid URL/);
  });
});
