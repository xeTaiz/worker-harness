/**
 * "This machine" detection (CONTRACTS §10): sha256 hex of the trimmed
 * `/etc/machine-id` equals a personal worker's `machine_id_hash`.
 */
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import type { WorkerView } from "./types.ts";

export const MACHINE_ID_PATH = "/etc/machine-id";

/** Returns null when the file is absent or empty (e.g. non-Linux hosts). */
export function localMachineIdHash(path = MACHINE_ID_PATH): string | null {
  let content: string;
  try {
    content = readFileSync(path, "utf8").trim();
  } catch {
    return null;
  }
  return content ? createHash("sha256").update(content).digest("hex") : null;
}

export function isThisMachine(worker: WorkerView, localHash: string | null): boolean {
  return (
    localHash !== null &&
    (worker.kind === "personal" || worker.kind === "pool") &&
    worker.machine_id_hash?.toLowerCase() === localHash
  );
}

