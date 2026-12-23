#!/usr/bin/env -S bun --no-env-file --config=/dev/null
/**
 * The `wh` command. The setup script bundles it into the single file `~/.local/bin/wh`.
 *
 * The flags matter: `wh` runs inside project checkouts, and Bun would otherwise take settings from
 * their `.env` (another server would receive the API key) and run code from their `bunfig.toml`.
 */
import { errorLine, installSshConfig, runSsh, sshProxy } from "../ssh.ts";
import { EACH_USAGE, runEach } from "./each.ts";
import { runTunnel } from "./tunnel.ts";
import { runWait } from "./wait.ts";

const USAGE = `Usage:
  wh ssh <worker> [command]    Run a command or open a shell on a worker (takes all ssh options)
  rsync -e 'wh ssh' <src> <worker>:<path>
  ${EACH_USAGE}
                               Run a command on several workers, show the last 200 lines of each
  wh wait <job>...             Wait for jobs to end, show their last log lines; 0 only if all finished with exit code 0
  wh tunnel <worker> <port>    Open a port of a worker on 127.0.0.1 of this machine until Ctrl-C, print its URL
  wh install-ssh-config        Make workers reachable as \`ssh wh-<worker>\` for other programs`;

async function main(args: string[]): Promise<number> {
  const [command, ...rest] = args;
  // In the bundle this is the installed file, which ssh starts again as ProxyCommand.
  const wh = import.meta.path;
  if (command === "ssh") return runSsh(rest, wh);
  if (command === "ssh-proxy" && rest.length === 1) return sshProxy(rest[0]);
  if (command === "each") return runEach(rest, wh);
  if (command === "wait" && rest.length > 0 && !rest[0].startsWith("-")) return runWait(rest);
  if (command === "tunnel" && rest.length === 2 && !rest[0].startsWith("-") && /^[1-9]\d{0,4}$/.test(rest[1]) && Number(rest[1]) <= 65535) {
    return runTunnel(rest[0], Number(rest[1]));
  }
  if (command === "install-ssh-config" && rest.length === 0) {
    console.log(installSshConfig(wh));
    return 0;
  }
  if (command === "--help" || command === "-h") {
    console.log(USAGE);
    return 0;
  }
  console.error(USAGE);
  return 2;
}

try {
  process.exit(await main(process.argv.slice(2)));
} catch (error) {
  console.error(errorLine(error));
  process.exit(1);
}
