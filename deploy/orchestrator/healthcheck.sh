#!/bin/bash
# Orchestrator health probes.
#
#   wh-healthcheck live    the API answers /api/v1/health (process liveness)
#   wh-healthcheck ready   live, the Tailnet bootstrap completed and tailscaled
#                          is still logged in: workers can register (HEALTHCHECK)
set -euo pipefail

mode="${1:-ready}"
api_port="${WH_API_PORT:-12889}"
ready_file="${WH_TAILNET_READY_FILE:-/run/wh/tailnet-ready}"
socket="${WH_TAILSCALE_SOCKET:-/var/run/tailscale/tailscaled.sock}"

curl -fsS --max-time 2 "http://127.0.0.1:${api_port}/api/v1/health" >/dev/null \
  || { echo "API not answering on :${api_port}"; exit 1; }
[ "$mode" = live ] && exit 0
[ "$mode" = ready ] || { echo "usage: wh-healthcheck live|ready" >&2; exit 2; }

[ -s "$ready_file" ] || { echo "Tailnet bootstrap has not completed"; exit 1; }
state="$(tailscale --socket="$socket" status --json 2>/dev/null \
  | sed -n 's/.*"BackendState": *"\([A-Za-z]*\)".*/\1/p' | head -n1 || true)"
[ "$state" = Running ] || { echo "Tailnet backend state: ${state:-unknown}"; exit 1; }
