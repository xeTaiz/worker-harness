/** `wh tunnel <worker> <port>`: a direct forward in the foreground. stdout carries only the URL. */
import { requestSignal, WhApi } from "../api.ts";
import { startForward } from "../forward.ts";
import { isThisMachine, localMachineIdHash } from "../machine.ts";
import { errorLine, resolveSshWorker } from "../ssh.ts";
import { writeAll } from "./output.ts";

/** Returns the exit code: 0 when the user ended it. */
export async function runTunnel(ref: string, remotePort: number): Promise<number> {
  const controller = new AbortController();
  const { signal } = controller;
  for (const name of ["SIGINT", "SIGTERM", "SIGHUP"] as const) process.on(name, () => controller.abort());
  const command = `wh tunnel ${ref} ${remotePort}`;
  let opened = false;
  try {
    const api = new WhApi();
    const worker = await resolveSshWorker(api, ref, requestSignal(signal));
    const forward = await startForward({ api, worker, remotePort, sameHost: isThisMachine(worker, localMachineIdHash()), signal });
    opened = true;
    signal.addEventListener("abort", () => void forward.stop(), { once: true });
    if (signal.aborted) void forward.stop();
    await writeAll(process.stdout, `${forward.url}\n`);
    console.error(`wh: port ${remotePort} of ${worker.name} is open at this URL on this machine until Ctrl-C`);
    await forward.done;
    return 0;
  } catch (error) {
    if (signal.aborted) return 0;
    console.error(errorLine(error));
    console.error(
      opened
        ? `wh: the tunnel is closed. When the worker is reachable and you still have access, run \`${command}\` again.`
        : "wh: no tunnel was opened. Where a direct connection is not possible, let your agent open one through the orchestrator (wh_dispatch tunnel, op=add, via=orchestrator).",
    );
    return 1;
  }
}
