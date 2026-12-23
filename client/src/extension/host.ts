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

/** What the body of a host background job receives. */
export interface AsyncJobContext {
  /** Aborted when the job is cancelled or the session ends. */
  signal: AbortSignal;
  /** Whether `signal` aborted because the session ended. */
  isShutdown(): boolean;
  /** Replaces the progress text of the job. */
  reportProgress(text: string): Promise<void>;
}

/**
 * Starts a background job and returns its ID at once. The host delivers the
 * resolved string, or the message of a rejection, to the agent as the result.
 * Throws when the session's job limit is reached. Jobs end with the session.
 */
export type StartAsyncJob = (label: string, run: (job: AsyncJobContext) => Promise<string>, options?: { intent?: string }) => string;

export interface HostContext {
  ui: CommandUI;
  sessionManager: {
    getSessionId(): string;
    /** Transcript entries of the active branch, oldest first. */
    getBranch?(): readonly unknown[];
    /** First line of the session file. */
    getHeader?(): unknown;
  };
  /** Whether the agent is not working. */
  isIdle?(): boolean;
  /** Missing in pi and in hosts without background jobs. */
  startAsyncJob?: StartAsyncJob;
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
  /** A branch from a message and one from `/btw` get a new session ID, but only `session_branch` tells it. */
  on(event: "session_start" | "session_switch" | "session_branch" | "session_shutdown", handler: (event: unknown, ctx: HostContext) => Promise<void> | void): void;
  sendMessage(message: HostMessage, options?: { deliverAs?: "steer" | "followUp" | "nextTurn" | "aside"; triggerTurn?: boolean }): Promise<void> | void;
}
