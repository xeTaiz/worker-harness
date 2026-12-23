/** `wh wait <job>...`: results go to stdout, progress and errors to stderr. */
import { WhApi } from "../api.ts";
import { errorLine } from "../ssh.ts";
import { formatJobEnd } from "../tools/format.ts";
import { waitForJob } from "../wait.ts";
import { writeAll } from "./output.ts";

/**
 * Prints each job when it ends. A job counts as 0 only when it finished with
 * exit code 0: a preempted or out-of-memory job can have that exit code too.
 * Returns the first other code in the order of `ids`.
 */
export async function runWait(ids: string[]): Promise<number> {
  const api = new WhApi();
  const { signal } = new AbortController();
  const codes = await Promise.all(
    ids.map(async (id) => {
      try {
        const { job, lines } = await waitForJob(api, id, signal, { onStatus: (text) => console.error(`job ${id}: ${text}`) });
        await writeAll(process.stdout, `${formatJobEnd(job, lines)}\n`);
        return job.state === "finished" && job.exit_code === 0 ? 0 : job.exit_code || 1;
      } catch (error) {
        console.error(`${errorLine(error)} (job ${id})`);
        return 1;
      }
    }),
  );
  return codes.find((code) => code !== 0) ?? 0;
}
