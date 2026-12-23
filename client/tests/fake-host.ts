/** Recording OMP host with background jobs (test-only). */
import type { ExtensionHost, HostContext, HostMessage, StartAsyncJob, ToolDefinition } from "../src/extension/host.ts";
import type { CommandUI } from "../src/extension/registry.ts";

const ui: CommandUI = {
  input: async () => undefined,
  select: async () => undefined,
  editor: async () => undefined,
  confirm: async () => false,
  notify: () => {},
};

export interface FakeJob {
  label: string;
  progress: string[];
  /** What the host delivers to the agent; null when the job was cancelled, whose late result is dropped. */
  result: Promise<{ ok: boolean; text: string } | null>;
  /** Like the job list: aborts the job, `shutdown` when the session ends. */
  cancel(shutdown?: boolean): void;
}

/** One entry of the transcript, shaped like the session files of omp 19.4.10. */
type Entry = Record<string, unknown>;

export class FakeHost implements ExtensionHost {
  /** The transcript. A resumed session continues with the one of the earlier host. */
  entries: Entry[] = [];
  /** While the agent is working, results are only queued. */
  busy = false;
  private queue: { jobId: string; label: string }[] = [];
  /** Set when the host has changed to another session but has not said so yet. */
  switchedTo: string | null = null;
  header: object = {};
  tools: Record<string, ToolDefinition> = {};
  handlers: Record<string, (event: unknown, ctx: HostContext) => unknown> = {};
  messages: { message: HostMessage; options?: object }[] = [];
  jobs: FakeJob[] = [];
  private delivered: (() => void) | null = null;

  registerTool(tool: ToolDefinition): void {
    this.tools[tool.name] = tool;
  }
  registerCommand(): void {}
  on(event: string, handler: (event: unknown, ctx: HostContext) => unknown): void {
    this.handlers[event] = handler;
  }
  sendMessage(message: HostMessage, options?: object): void {
    this.messages.push({ message, options });
    this.delivered?.();
  }
  nextMessage(): Promise<void> {
    const { promise, resolve } = Promise.withResolvers<void>();
    this.delivered = resolve;
    return promise;
  }
  /** First line of each delivered message. */
  titles(): string[] {
    return this.messages.map(({ message }) => message.content.split("\n")[0]);
  }
  /** Without `startAsyncJob`, like a host that has no background jobs. */
  context(sessionId: string): HostContext {
    return { ui, sessionManager: { getSessionId: () => this.switchedTo ?? sessionId, getBranch: () => this.entries, getHeader: () => this.header }, isIdle: () => !this.busy };
  }
  /** The agent's next step: it gets the queued results, as a message or as the answer of `wait`. */
  step(as: "message" | "wait" = "message"): void {
    this.busy = false;
    const jobs = this.queue.splice(0);
    if (!jobs.length) return;
    const timestamp = new Date().toISOString();
    if (as === "message") {
      this.entries.push({ type: "custom_message", customType: "async-result", timestamp, details: { jobs } });
    } else {
      const rows = jobs.map(({ jobId, label }) => ({ id: jobId, label, status: "completed" }));
      this.entries.push({ type: "message", timestamp, message: { role: "toolResult", toolName: "wait", details: { op: "wait", jobs: rows } } });
    }
  }
  /** What `/new`, a context reset and quitting do with results that the agent has not got yet. */
  dropQueue(): void {
    this.queue = [];
  }
  jobContext(sessionId: string): HostContext {
    return { ...this.context(sessionId), startAsyncJob: this.startAsyncJob };
  }

  private readonly startAsyncJob: StartAsyncJob = (label, run) => {
    const controller = new AbortController();
    let shutdown = false;
    const progress: string[] = [];
    const body = run({ signal: controller.signal, isShutdown: () => shutdown, reportProgress: async (text) => void progress.push(text) });
    const jobId = `job-${this.jobs.length + 1}`;
    const settled = body
      .then(
        (text) => ({ ok: true, text }),
        (error: Error) => ({ ok: false, text: error.message }),
      )
      .then((result) => {
        if (controller.signal.aborted) return result;
        this.queue.push({ jobId, label });
        if (!this.busy) this.step();
        return result;
      });
    this.jobs.push({
      label,
      progress,
      result: settled.then((result) => (controller.signal.aborted ? null : result)),
      cancel: (atShutdown = false) => {
        shutdown = atShutdown;
        controller.abort();
      },
    });
    return jobId;
  };
}
