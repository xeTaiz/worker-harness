/**
 * Connection resolution (CONTRACTS §10). Resolved on every use so a key
 * rotated on disk takes effect without restarting the agent. Fails closed:
 * an explicitly configured source that is unusable is an error, never a
 * reason to fall through to the next source.
 */
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { field } from "./json.ts";

export interface Connection {
  /** Orchestrator base URL without trailing slash and without `/api/v1`. */
  baseUrl: string;
  apiKey: string;
}

export type Env = Record<string, string | undefined>;

export class ConfigError extends Error {
  override name = "ConfigError";
}

const KEY_PREFIX = "whk_";

export function configDir(env: Env): string {
  return join(env.HOME || homedir(), ".config", "worker-harness");
}

export function secretsDir(env: Env): string {
  const override = env.AGENT_SECRETS_DIR?.trim();
  return override || join(env.HOME || homedir(), ".config", "agent-secrets");
}

function readOptional(path: string): string | null {
  try {
    return readFileSync(path, "utf8");
  } catch (error) {
    if (field(error, "code") === "ENOENT") return null;
    throw new ConfigError(`Cannot read ${path}: ${String(field(error, "message") ?? error)}`);
  }
}

function checkKey(key: string, source: string): string {
  const trimmed = key.trim();
  if (!trimmed) throw new ConfigError(`Worker Harness API key from ${source} is empty.`);
  if (!trimmed.startsWith(KEY_PREFIX) || /\s/.test(trimmed)) {
    throw new ConfigError(
      `Worker Harness API key from ${source} is malformed (expected one token starting with "${KEY_PREFIX}").`,
    );
  }
  return trimmed;
}

export function resolveApiKey(env: Env): string {
  if (env.WH_API_KEY !== undefined) return checkKey(env.WH_API_KEY, "WH_API_KEY");
  if (env.WH_API_KEY_FILE !== undefined) {
    const path = env.WH_API_KEY_FILE.trim();
    if (!path) throw new ConfigError("WH_API_KEY_FILE is set but empty.");
    const content = readOptional(path);
    if (content === null) throw new ConfigError(`WH_API_KEY_FILE points to ${path}, which does not exist.`);
    return checkKey(content, path);
  }
  const path = join(secretsDir(env), "worker-harness.api-key");
  const content = readOptional(path);
  if (content === null) {
    throw new ConfigError(
      "No Worker Harness API key configured. Create a key on the Worker Harness web page " +
        `(or redeem an invite) and either set WH_API_KEY, set WH_API_KEY_FILE, or save it to ${path} (mode 600).`,
    );
  }
  return checkKey(content, path);
}

function normalizeUrl(raw: string, source: string): string {
  const value = raw.trim();
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new ConfigError(`Orchestrator URL from ${source} is not a valid URL: ${JSON.stringify(value)}`);
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    throw new ConfigError(`Orchestrator URL from ${source} must use http or https.`);
  }
  if (url.search || url.hash) throw new ConfigError(`Orchestrator URL from ${source} must not contain a query or fragment.`);
  return url.toString().replace(/\/+$/, "");
}

export function resolveBaseUrl(env: Env): string {
  if (env.WH_ORCHESTRATOR_URL !== undefined && env.WH_ORCHESTRATOR_URL.trim()) {
    return normalizeUrl(env.WH_ORCHESTRATOR_URL, "WH_ORCHESTRATOR_URL");
  }
  const path = join(configDir(env), "config.json");
  const content = readOptional(path);
  const missing = new ConfigError(
    `No orchestrator URL configured. Set WH_ORCHESTRATOR_URL or write {"orchestrator_url": "https://..."} to ${path}.`,
  );
  if (content === null) throw missing;
  let parsed: unknown;
  try {
    parsed = JSON.parse(content);
  } catch {
    throw new ConfigError(`${path} is not valid JSON.`);
  }
  const value = field(parsed, "orchestrator_url");
  if (value === undefined) throw missing;
  if (typeof value !== "string") throw new ConfigError(`${path}: "orchestrator_url" must be a string.`);
  return normalizeUrl(value, path);
}

export function resolveConnection(env: Env = process.env): Connection {
  return { baseUrl: resolveBaseUrl(env), apiKey: resolveApiKey(env) };
}
