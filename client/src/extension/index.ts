/**
 * OMP/pi extension: registers `wh_read` and `wh_dispatch`, slice commands, and
 * relays this user's events into the session as aside messages.
 */
import { WhApi } from "../api.ts";
import { startEventRelay, type EventRelay } from "../notifications.ts";
import { buildRegistry } from "../setup.ts";
import { SessionStore } from "../state.ts";
import type { ExtensionHost, HostContext, ToolResult } from "./host.ts";
import type { GroupedTool } from "./registry.ts";

export interface ExtensionOptions {
  api?: WhApi;
  localHash?: string | null;
  env?: Record<string, string | undefined>;
  log?: (message: string) => void;
}

const LABELS = { wh_read: "Worker Harness Read", wh_dispatch: "Worker Harness Dispatch" };

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function registerExtension(host: ExtensionHost, options: ExtensionOptions = {}): void {
  const api = options.api ?? new WhApi();
  const env = options.env ?? process.env;
  const log = options.log ?? ((message: string) => console.warn(`[worker-harness] ${message}`));
  const registry = buildRegistry(api, options.localHash);
  let relay: EventRelay | null = null;

  const stopRelay = () => {
    relay?.stop();
    relay = null;
  };

  /** Never throws: a broken event stream must not break the session or the tools. */
  const startRelay = (ctx: HostContext) => {
    stopRelay();
    let current: EventRelay;
    try {
      current = startEventRelay({
        api,
        store: new SessionStore(`omp:${ctx.sessionManager.getSessionId()}`, env),
        onError: (error) => log(`event stream: ${errorText(error)}`),
        deliver: async (notification) => {
          await host.sendMessage(
            { customType: "worker-harness-event", content: notification.content, display: true, details: notification.meta },
            { deliverAs: "aside", triggerTurn: true },
          );
        },
      });
    } catch (error) {
      log(`event notifications unavailable: ${errorText(error)}`);
      return;
    }
    relay = current;
    current.done.catch((error) => {
      if (relay === current) log(`event notifications stopped: ${errorText(error)}`);
    });
  };

  const register = (tool: GroupedTool) => {
    host.registerTool({
      name: tool.name,
      label: LABELS[tool.name],
      description: tool.description(),
      parameters: tool.schema(),
      async execute(_toolCallId, params, signal): Promise<ToolResult> {
        const result = await tool.execute(params, { recipient: relay?.recipient, signal });
        return { content: [{ type: "text", text: result.text }], details: result.details };
      },
    });
  };
  register(registry.read);
  register(registry.dispatch);

  for (const [name, command] of registry.commands()) {
    host.registerCommand(name, {
      description: command.description,
      async handler(args, ctx) {
        try {
          const text = await command.handler(args, ctx.ui);
          if (text) await host.sendMessage({ customType: "worker-harness-command", content: text, display: true });
        } catch (error) {
          ctx.ui.notify(errorText(error), "error");
        }
      },
    });
  }

  host.on("session_start", (_event, ctx) => startRelay(ctx));
  host.on("session_switch", (_event, ctx) => startRelay(ctx));
  host.on("session_shutdown", stopRelay);
}

export default function workerHarnessExtension(host: ExtensionHost): void {
  registerExtension(host);
}
