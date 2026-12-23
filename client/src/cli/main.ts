#!/usr/bin/env -S bun --no-env-file --config=/dev/null
/**
 * The `wh` command. The setup script bundles it into the single file `~/.local/bin/wh`.
 *
 * The flags matter: `wh` runs inside project checkouts, and Bun would otherwise take settings from
 * their `.env` (another server would receive the API key) and run code from their `bunfig.toml`.
 */
import { errorLine, installSshConfig, runSsh, sshProxy } from "../ssh.ts";

const USAGE = `Usage:
  wh ssh <worker> [command]    Run a command or open a shell on a worker (takes all ssh options)
  rsync -e 'wh ssh' <src> <worker>:<path>
  wh install-ssh-config        Make workers reachable as \`ssh wh-<worker>\` for other programs`;

async function main(args: string[]): Promise<number> {
  const [command, ...rest] = args;
  // In the bundle this is the installed file, which ssh starts again as ProxyCommand.
  const wh = import.meta.path;
  if (command === "ssh") return runSsh(rest, wh);
  if (command === "ssh-proxy" && rest.length === 1) return sshProxy(rest[0]);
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
