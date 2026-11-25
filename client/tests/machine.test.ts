import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { isThisMachine, localMachineIdHash } from "../src/machine.ts";
import { formatWorkers } from "../src/tools/format.ts";
import { worker } from "./fixtures.ts";

const MACHINE_ID = "0123456789abcdef0123456789abcdef";
const HASH = createHash("sha256").update(MACHINE_ID).digest("hex");

function machineIdFile(content: string): string {
  const path = join(mkdtempSync(join(tmpdir(), "wh-machine-")), "machine-id");
  writeFileSync(path, content);
  return path;
}

describe("localMachineIdHash", () => {
  test("hashes the trimmed machine id", () => {
    expect(localMachineIdHash(machineIdFile(`${MACHINE_ID}\n`))).toBe(HASH);
  });

  test("absent or empty machine id yields no identity", () => {
    expect(localMachineIdHash("/nonexistent/machine-id")).toBeNull();
    expect(localMachineIdHash(machineIdFile("\n"))).toBeNull();
  });
});

describe("this machine", () => {
  test("only a personal worker with the matching hash is this machine", () => {
    expect(isThisMachine(worker({ kind: "personal", machine_id_hash: HASH }), HASH)).toBe(true);
    expect(isThisMachine(worker({ kind: "personal", machine_id_hash: HASH.toUpperCase() }), HASH)).toBe(true);
    expect(isThisMachine(worker({ kind: "personal", machine_id_hash: "f".repeat(64) }), HASH)).toBe(false);
    expect(isThisMachine(worker({ kind: "shared", machine_id_hash: HASH }), HASH)).toBe(false);
    expect(isThisMachine(worker({ kind: "personal", machine_id_hash: null }), HASH)).toBe(false);
    expect(isThisMachine(worker({ kind: "personal", machine_id_hash: HASH }), null)).toBe(false);
  });

  test("worker listing labels kind, group and this machine", () => {
    const text = formatWorkers(
      [
        worker({ name: "laptop", kind: "personal", machine_id_hash: HASH, group: { id: "g1", name: "personal-alice", kind: "personal" } }),
        worker({ name: "gpu-box", kind: "shared", machine_id_hash: null, group: { id: "g2", name: "shared", kind: "shared" } }),
      ],
      HASH,
    );
    const [laptop, gpuBox] = text.split("\n");
    expect(laptop).toStartWith("laptop [personal, group personal-alice, this machine]");
    expect(gpuBox).toStartWith("gpu-box [shared, group shared]");
  });
});
