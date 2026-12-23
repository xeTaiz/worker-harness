/**
 * Tool registry shared by the OMP extension and the MCP server.
 *
 * Hook interface for other client slices (e.g. `src/slurm/`): a slice exports
 * `register(registry: HarnessRegistry, api)` and calls
 *
 * - `addDispatchAction(name, properties, handler, description?)` to add a
 *   `wh_dispatch` action. `properties` are plain JSON Schema property objects
 *   merged into `wh_dispatch`'s flat parameter object (all optional on the
 *   wire); the handler receives only the keys it declared, already checked
 *   against those schemas, and enforces its own required fields by throwing.
 *   A property name shared with another action must have the same `type`.
 * - `addCommand(name, handler, description?)` to add an interactive slash
 *   command (OMP only; MCP has no UI). The handler gets the raw argument
 *   string and an interactive `CommandUI`; its returned text is posted to the
 *   conversation.
 *
 * Handlers report failure by throwing; the hosts turn that into a tool error.
 */
import { validate, type JsonSchemaProperty, type ObjectSchema } from "../tools/schema.ts";
import type { JobView } from "../types.ts";

export type { JsonSchemaProperty } from "../tools/schema.ts";

export interface DispatchContext {
  /** Event sub-address of the calling session; pass it as `recipient` on created jobs. */
  recipient?: string;
  signal?: AbortSignal;
  /** Lets the host report the end of an unfinished job as a background job; false when only the event will tell it. */
  trackJob?: (job: JobView) => boolean;
  /** Delivers the first log line that matches `pattern` to the calling session. */
  watchLog?: (jobId: string, pattern: string) => void;
}

export interface DispatchResult {
  text: string;
  details?: unknown;
}

export type DispatchActionHandler = (params: Record<string, unknown>, context: DispatchContext) => Promise<DispatchResult>;

export interface CommandUI {
  input(title: string, placeholder?: string): Promise<string | undefined>;
  select(title: string, options: string[]): Promise<string | undefined>;
  editor(title: string, prefill?: string): Promise<string | undefined>;
  confirm(title: string, message: string): Promise<boolean>;
  notify(message: string, type?: "info" | "warning" | "error" | "success"): void;
}

export type CommandHandler = (args: string, ui: CommandUI) => Promise<string>;

export interface HarnessRegistry {
  addDispatchAction(name: string, properties: Record<string, JsonSchemaProperty>, handler: DispatchActionHandler, description?: string): void;
  addCommand(name: string, handler: CommandHandler, description?: string): void;
}

export interface ActionSpec {
  description: string;
  properties: Record<string, JsonSchemaProperty>;
  required: string[];
  run: DispatchActionHandler;
}

export interface CommandSpec {
  description: string;
  handler: CommandHandler;
}

export type ToolName = "wh_read" | "wh_dispatch";

const ACTION_NAME = /^[a-z][a-z0-9_]*$/;

/** Part of both tool descriptions: SSH has no tool call, so agents learn it here. */
const SSH_HINT =
  "To run commands or copy files on a worker, use your shell: `wh ssh <worker> <command>`, `rsync -e 'wh ssh' <src> <worker>:<path>`. The connection opens on demand, no setup call is needed. `wh each --workers a,b -- <command>` runs a command on several workers. Use `run` for long or GPU work: SSH sessions get no GPUs on shared workers and are not queued.";

/** One grouped tool: an `action` discriminator plus the union of every action's parameters. */
export class GroupedTool {
  private readonly actions: Record<string, ActionSpec> = {};

  constructor(
    readonly name: ToolName,
    private readonly summary: string,
  ) {}

  add(action: string, spec: ActionSpec): void {
    if (!ACTION_NAME.test(action)) throw new Error(`Invalid action name ${JSON.stringify(action)}`);
    if (Object.hasOwn(this.actions, action)) throw new Error(`${this.name} action ${action} is already registered`);
    if ("action" in spec.properties) throw new Error(`${this.name} action ${action} must not declare an "action" parameter`);
    for (const [key, property] of Object.entries(spec.properties)) {
      for (const [other, existing] of Object.entries(this.actions)) {
        const clash = existing.properties[key];
        if (clash && clash.type !== property.type) {
          throw new Error(`${this.name} parameter ${key}: action ${action} declares ${property.type}, action ${other} declares ${clash.type}`);
        }
      }
    }
    this.actions[action] = spec;
  }

  actionNames(): string[] {
    return Object.keys(this.actions);
  }

  description(): string {
    const lines = Object.entries(this.actions).map(([action, spec]) => {
      const required = spec.required.length ? ` Requires ${spec.required.join(", ")}.` : "";
      return `- ${action}: ${spec.description}${required}`;
    });
    return `${this.summary}\nActions:\n${lines.join("\n")}\n${SSH_HINT}`;
  }

  /** Flat JSON Schema for hosts: first declaration of a shared parameter wins its description. */
  schema(): ObjectSchema {
    const properties: Record<string, JsonSchemaProperty> = {
      action: { type: "string", enum: this.actionNames(), description: "Operation to perform" },
    };
    for (const spec of Object.values(this.actions)) {
      for (const [key, property] of Object.entries(spec.properties)) {
        properties[key] ??= property;
      }
    }
    return { type: "object", properties, required: ["action"], additionalProperties: false };
  }

  async execute(params: unknown, context: DispatchContext): Promise<DispatchResult> {
    if (params === null || typeof params !== "object" || Array.isArray(params) || !("action" in params)) {
      throw new Error(`${this.name} requires an "action" (one of ${this.actionNames().join(", ")})`);
    }
    const { action, ...rest } = params;
    if (typeof action !== "string" || !Object.hasOwn(this.actions, action)) {
      throw new Error(`Unknown ${this.name} action ${JSON.stringify(action)}; expected one of ${this.actionNames().join(", ")}`);
    }
    const spec = this.actions[action];
    const problem = validate(rest, { type: "object", properties: spec.properties, required: spec.required, additionalProperties: false });
    if (problem) throw new Error(`${this.name} ${action}: ${problem}`);
    return spec.run(rest, context);
  }
}

/** Both grouped tools plus slash commands; implements the slice hook interface. */
export class ToolRegistry implements HarnessRegistry {
  readonly read = new GroupedTool("wh_read", "Inspect Worker Harness workers, storages, leases, queues, jobs and job logs.");
  readonly dispatch = new GroupedTool(
    "wh_dispatch",
    "Run and manage Worker Harness jobs, queue order, tunnels, notebooks and ephemeral workers.",
  );
  private readonly commandTable: Record<string, CommandSpec> = {};
  /** Ends what the actions keep open for the agent session. The registry stays usable for a next session. */
  close: () => Promise<void> = async () => {};

  tool(name: string): GroupedTool | undefined {
    return name === "wh_read" ? this.read : name === "wh_dispatch" ? this.dispatch : undefined;
  }

  addDispatchAction(name: string, properties: Record<string, JsonSchemaProperty>, handler: DispatchActionHandler, description = name): void {
    this.dispatch.add(name, { description, properties, required: [], run: handler });
  }

  addCommand(name: string, handler: CommandHandler, description = `Worker Harness: ${name}`): void {
    if (Object.hasOwn(this.commandTable, name)) throw new Error(`Command ${name} is already registered`);
    this.commandTable[name] = { description, handler };
  }

  commands(): [string, CommandSpec][] {
    return Object.entries(this.commandTable);
  }
}
