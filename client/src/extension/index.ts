/**
 * OMP/pi extension: registers `wh_read` and `wh_dispatch`, slice commands, and
 * relays this user's events into the session as aside messages.
 */
import { WhApi } from "../api.ts";
import { field } from "../json.ts";
import { startEventRelay, type EventRelay, type EventRelayOptions } from "../notifications.ts";
import { buildRegistry } from "../setup.ts";
import { SessionStore } from "../state.ts";
import type { ExtensionHost, HostContext, ToolResult } from "./host.ts";
import type { GroupedTool } from "./registry.ts";
import { showsResult } from "./transcript.ts";

export interface ExtensionOptions {
  api?: WhApi;
  localHash?: string | null;
  env?: Record<string, string | undefined>;
  log?: (message: string) => void;
  /** Tests shorten these. */
  pace?: Pick<EventRelayOptions, "reconnectMs" | "confirmMs">;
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
  let started: EventRelay | null = null;
  /** Null once no events arrive any more; `run` then recommends `wh wait`. */
  let relay: EventRelay | null = null;
  let sessionId: string | null = null;

  const stopRelay = () => {
    started?.stop();
    started = relay = null;
  };

  /** Never throws: a broken event stream must not break the session or the tools. */
  const startRelay = (ctx: HostContext) => {
    stopRelay();
    sessionId = ctx.sessionManager.getSessionId();
    let current: EventRelay;
    try {
      let sessionId = ctx.sessionManager.getSessionId();
      current = startEventRelay({
        api,
        store: new SessionStore(`omp:${sessionId}`, env),
        ...options.pace,
        results: { isShown: (result) => showsResult(ctx, result), isIdle: () => ctx.isIdle?.() ?? true },
        onError: (error) => log(`notifications: ${errorText(error)}`),
        deliver: async (notification) => {
          // omp changes the session before it says so; the next relay of this session delivers instead.
          // Without a word it only gives the same conversation a new ID, when another process has taken over its file.
          const { sessionManager } = ctx;
          if (field(sessionManager.getHeader?.(), "continuationOf") === sessionId) sessionId = sessionManager.getSessionId();
          if (sessionManager.getSessionId() !== sessionId) throw new Error("the host has switched to another session");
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
    started = relay = current;
    current.done.catch((error) => {
      if (relay !== current) return;
      relay = null;
      log(`event notifications stopped: ${errorText(error)}`);
    });
  };

  const register = (tool: GroupedTool) => {
    host.registerTool({
      name: tool.name,
      label: LABELS[tool.name],
      description: tool.description(),
      parameters: tool.schema(),
      async execute(_toolCallId, params, signal, _onUpdate, ctx): Promise<ToolResult> {
        // The session of this call: the relay changes when the user switches sessions meanwhile.
        const session = relay;
        const result = await tool.execute(params, {
          recipient: session?.recipient,
          signal,
          trackJob: session && ctx.startAsyncJob ? (job) => session.trackJob(job, (...args) => ctx.startAsyncJob!(...args)) : undefined,
          watchLog: session?.watchLog,
        });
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
  const onNewSession = async (_event: unknown, ctx: HostContext) => {
    const previous = sessionId;
    startRelay(ctx);
    if (sessionId !== previous) await registry.close();
  };
  host.on("session_switch", onNewSession);
  host.on("session_branch", onNewSession);
  host.on("session_shutdown", async () => {
    stopRelay();
    await registry.close();
  });
}

export default function workerHarnessExtension(host: ExtensionHost): void {
  registerExtension(host);
}
