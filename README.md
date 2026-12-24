# Worker Harness

Shared GPU workers, a job queue and direct tunnels to workers, used from OMP/pi (extension) and
Claude Code (MCP server). Design: [ARCHITECTURE.md](ARCHITECTURE.md);
interfaces: [docs/CONTRACTS.md](docs/CONTRACTS.md); operating the server:
[deploy/README.md](deploy/README.md).

## Getting started

1. Sign in to the web UI (e.g. https://worker-harness.d0me.xyz) and open **Get started**.
2. Optionally tick "also set up this machine as my personal worker", then
   create the command. It looks like

   ```bash
   curl -fsSL https://worker-harness.d0me.xyz/setup/<token> | bash
   ```

3. Run it in a terminal on your machine, as your own user. It stores a new API
   key in `~/.config/agent-secrets/worker-harness.api-key` (or `$AGENT_SECRETS_DIR`),
   writes `config.json` in `~/.config/worker-harness/`, installs the OMP extension if `omp` is
   installed, registers the `worker-harness` MCP server with Claude Code if
   `claude` is installed, and installs the personal worker if you asked for it.
   The command works once and expires after an hour; rerun with a fresh command
   to update.
4. Check: in `omp`, the tools `wh_read` and `wh_dispatch` are available;
   `claude mcp list` shows `worker-harness`.

Manual setup (API key + commands) is under **Get started → Advanced** and in
[docs/CONTRACTS.md §10](docs/CONTRACTS.md#10-client).
