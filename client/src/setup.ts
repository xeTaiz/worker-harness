/** Builds the complete tool registry (core actions + other client slices) for both hosts. */
import { WhApi } from "./api.ts";
import type { ToolRegistry } from "./extension/registry.ts";
import { localMachineIdHash } from "./machine.ts";
import { registerSlurm } from "./slurm/index.ts";
import { createToolRegistry } from "./tools/actions.ts";

export function buildRegistry(api: WhApi, localHash: string | null = localMachineIdHash()): ToolRegistry {
  const registry = createToolRegistry(api, localHash);
  registerSlurm(registry, api);
  return registry;
}
