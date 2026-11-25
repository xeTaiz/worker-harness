/**
 * The subset of the OMP/pi `ExtensionAPI` this extension uses, declared
 * structurally so the package needs no host dependency (the host injects the
 * real object) and tests can supply a recording fake.
 */
import type { CommandUI } from "./registry.ts";

export interface ToolResult {
  content: { type: "text"; text: string }[];
  details?: unknown;
}

export interface HostContext {
  ui: CommandUI;
  sessionManager: { getSessionId(): string };
}

export interface ToolDefinition {
  name: string;
  label: string;
  description: string;
  /** Plain JSON Schema object; both OMP and pi accept it. */
  parameters: object;
  execute(toolCallId: string, params: Record<string, unknown>, signal: AbortSignal | undefined, onUpdate: unknown, ctx: HostContext): Promise<ToolResult>;
}

export interface HostMessage {
  customType: string;
  content: string;
  display: boolean;
  details?: unknown;
}

export interface ExtensionHost {
  registerTool(tool: ToolDefinition): void;
  registerCommand(name: string, command: { description: string; handler(args: string, ctx: HostContext): Promise<void> }): void;
  on(event: "session_start" | "session_switch" | "session_shutdown", handler: (event: unknown, ctx: HostContext) => Promise<void> | void): void;
  sendMessage(message: HostMessage, options?: { deliverAs?: "steer" | "followUp" | "nextTurn" | "aside"; triggerTurn?: boolean }): Promise<void> | void;
}
