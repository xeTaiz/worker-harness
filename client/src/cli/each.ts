/** `wh each`: runs one command on several workers, each through its own `wh ssh`. */
import { parseArgs } from "node:util";
import { stripControl } from "../tools/format.ts";
import { writeAll } from "./output.ts";

export const EACH_USAGE = "wh each --workers a,b [--timeout 60] -- <command>";
const MAX_LINES = 200;
const MAX_LINE_CHARS = 8192;
const MAX_TIMEOUT_SECONDS = 86_400;
const KILL_AFTER_MS = 3000;
/** Time to read what ssh wrote before it ended. */
const DRAIN_MS = 1000;
/** ssh itself failed; the other codes come from the command. */
const SSH_FAILED = 255;

interface EachOptions {
  workers: string[];
  seconds: number;
  command: string[];
}

function parse(args: string[]): EachOptions {
  const { values, positionals } = parseArgs({ args, options: { workers: { type: "string" }, timeout: { type: "string", default: "60" } }, allowPositionals: true });
  const workers = [...new Set((values.workers ?? "").split(",").map((name) => name.trim()).filter(Boolean))];
  const seconds = Number(values.timeout);
  if (workers.length === 0) throw new Error("--workers needs at least one worker");
  if (!(seconds > 0 && seconds <= MAX_TIMEOUT_SECONDS)) throw new Error(`--timeout must be a number of seconds above 0, at most ${MAX_TIMEOUT_SECONDS}`);
  if (positionals.length === 0) throw new Error("the command is missing");
  return { workers, seconds, command: positionals };
}

/** Calls `onLine` with each line until the end or `signal`. Of a line redrawn with carriage returns, only the last state counts. */
async function readLines(stream: ReadableStream<Uint8Array>, signal: AbortSignal, onLine: (line: string) => void): Promise<void> {
  const emit = (line: string) => {
    const last = line.split("\r").findLast((part) => part !== "") ?? "";
    onLine(stripControl(last.length > MAX_LINE_CHARS ? `(cut) ${last.slice(-MAX_LINE_CHARS)}` : last));
  };
  const decoder = new TextDecoder();
  const reader = stream.getReader();
  // Ends a pending read as if the stream had ended.
  signal.addEventListener("abort", () => void reader.cancel().catch(() => {}), { once: true });
  let rest = "";
  for (let chunk = await reader.read(); !chunk.done; chunk = await reader.read()) {
    const lines = (rest + decoder.decode(chunk.value, { stream: true })).split("\n");
    // More than is shown, so that `emit` still sees that the line was too long.
    rest = lines.pop()!.slice(-2 * MAX_LINE_CHARS);
    for (const line of lines) emit(line);
  }
  if (rest) emit(rest);
}

interface Result {
  worker: string;
  code: number;
  timedOut: boolean;
}

/** Runs the command on one worker and prints its last lines, both streams apart, when it has ended. */
async function runOn(worker: string, options: EachOptions, wh: string): Promise<Result> {
  // `wh` itself is started, not `bun`: its first line keeps out the settings of the current directory.
  // The process group makes the timeout reach ssh too, and the death signal ends ssh with this process.
  // `--` keeps ssh from reading options in the worker name or the command.
  const child = Bun.spawn(["setpriv", "--pdeathsig", "TERM", wh, "ssh", "--", worker, ...options.command], {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
    detached: true,
  });
  const kill = (signal: NodeJS.Signals) => {
    try {
      process.kill(-child.pid, signal);
    } catch {
      // The group has ended in the meantime.
    }
  };
  let timedOut = false;
  let timer = setTimeout(() => {
    timedOut = true;
    kill("SIGTERM");
    timer = setTimeout(() => kill("SIGKILL"), KILL_AFTER_MS);
  }, options.seconds * 1000);

  const lines: { stream: "stdout" | "stderr"; text: string }[] = [];
  let dropped = 0;
  const keep = (stream: "stdout" | "stderr") => (text: string) => {
    lines.push({ stream, text });
    if (lines.length <= MAX_LINES) return;
    lines.shift();
    dropped++;
  };
  const drained = new AbortController();
  const reading = Promise.all([readLines(child.stdout, drained.signal, keep("stdout")), readLines(child.stderr, drained.signal, keep("stderr"))]);
  const code = await child.exited;
  clearTimeout(timer);
  // A stopped ssh leaves the pipes open in the process of the shared connection for as long as the remote command runs.
  timer = setTimeout(() => drained.abort(), DRAIN_MS);
  await reading;
  clearTimeout(timer);

  const text = { stdout: dropped ? `[${worker}] (${dropped} earlier lines not shown)\n` : "", stderr: "" };
  for (const line of lines) text[line.stream] += `[${worker}] ${line.text}\n`;
  await writeAll(process.stdout, text.stdout);
  await writeAll(process.stderr, text.stderr);
  return { worker, code, timedOut };
}

/** Returns 0 only if the command succeeded on every worker. */
export async function runEach(args: string[], wh: string): Promise<number> {
  let options: EachOptions;
  try {
    options = parse(args);
  } catch (error) {
    console.error(`wh each: ${error instanceof Error ? error.message : String(error)}\nUsage: ${EACH_USAGE}`);
    return 2;
  }
  const results = await Promise.all(options.workers.map((worker) => runOn(worker, options, wh)));
  const failures = results.filter((result) => result.timedOut || result.code !== 0);
  const report = (title: string, entries: string[]) => {
    if (entries.length) console.error(`wh each: ${title}: ${entries.join(", ")}`);
  };
  report("failed", failures.filter(({ timedOut, code }) => !timedOut && code !== SSH_FAILED).map(({ worker, code }) => `${worker} (exit code ${code})`));
  report(`timed out after ${options.seconds} s (the command may still run there)`, failures.filter(({ timedOut }) => timedOut).map(({ worker }) => worker));
  report("unreachable", failures.filter(({ timedOut, code }) => !timedOut && code === SSH_FAILED).map(({ worker }) => worker));
  return failures.length ? 1 : 0;
}
