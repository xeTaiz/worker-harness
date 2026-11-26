#!/bin/bash
# Orchestrator container entrypoint: kernel-mode tailscaled with persisted
# identity, Tailnet join in the background, then `wh-server serve`.
#
# Supervision: the container exits when wh-server or tailscaled exits, and
# also when the Tailnet bootstrap fails permanently (identity rejected with no
# pre-auth key, tailscaled gone): an API without a Tailnet cannot register any
# worker. A successful join writes $WH_TAILNET_READY_FILE, which the
# HEALTHCHECK (wh-healthcheck ready) requires in addition to API liveness.
#
# Kernel (TUN) mode is required, not userspace networking: the registration
# listener resolves workers with WhoIs(peer IP), and userspace tailscaled
# delivers inbound connections from 127.0.0.1, which would hide the peer.
set -euo pipefail

log() { echo "[entrypoint] $*"; }

TS_LOGIN_SERVER="${TS_LOGIN_SERVER:?TS_LOGIN_SERVER must name the Headscale URL}"
TS_AUTHKEY_FILE="${TS_AUTHKEY_FILE:-/run/secrets/ts_authkey}"
TS_HOSTNAME="${TS_HOSTNAME:-wh-orchestrator}"
TS_UP_TIMEOUT="${TS_UP_TIMEOUT:-30}"
TS_STATE_DIR="${TS_STATE_DIR:-/var/lib/tailscale}"
TS_STATE_FILE="$TS_STATE_DIR/tailscaled.state"
TS_SOCKET="${WH_TAILSCALE_SOCKET:-/var/run/tailscale/tailscaled.sock}"
WH_TAILNET_READY_FILE="${WH_TAILNET_READY_FILE:-/run/wh/tailnet-ready}"

TS_AUTHKEY=""
if [ -s "$TS_AUTHKEY_FILE" ]; then
  TS_AUTHKEY="$(tr -d '[:space:]' <"$TS_AUTHKEY_FILE")"
fi

if [ -z "$TS_AUTHKEY" ] && [ ! -s "$TS_STATE_FILE" ]; then
  log "ERROR: no saved Tailnet identity and $TS_AUTHKEY_FILE is empty; a pre-auth key is required for the first join"
  exit 1
fi

mkdir -p "$TS_STATE_DIR" "$(dirname "$TS_SOCKET")" "$(dirname "${WH_DB_PATH:-/var/lib/wh/wh.sqlite}")" \
  "$(dirname "$WH_TAILNET_READY_FILE")"
# Readiness is earned per container start, never inherited.
rm -f "$WH_TAILNET_READY_FILE"

log "starting tailscaled (kernel mode)"
tailscaled --state="$TS_STATE_FILE" --socket="$TS_SOCKET" &
TAILSCALED_PID=$!

ts() { tailscale --socket="$TS_SOCKET" "$@"; }

backend_state() {
  ts status --json 2>/dev/null \
    | sed -n 's/.*"BackendState": *"\([A-Za-z]*\)".*/\1/p' | head -n1
}

wait_for_local_api() {
  for _ in $(seq 1 30); do
    if ts status --json >/dev/null 2>&1; then
      return 0
    fi
    if ! kill -0 "$TAILSCALED_PID" 2>/dev/null; then
      log "ERROR: tailscaled exited before its local API became ready"
      return 1
    fi
    sleep 1
  done
  log "ERROR: tailscaled local API did not become ready"
  return 1
}

# Passing --authkey forces a fresh registration even when the saved identity
# is valid, and a spent single-use key then logs the node out. Restore the
# saved identity first; use the key only when the backend reports NeedsLogin.
needs_authkey() {
  if [ ! -s "$TS_STATE_FILE" ]; then
    return 0
  fi
  for _ in $(seq 1 15); do
    case "$(backend_state)" in
      NeedsLogin) return 0 ;;
      Running) return 1 ;;
    esac
    sleep 1
  done
  return 1
}

bootstrap_tailnet() {
  wait_for_local_api
  local use_authkey=false
  if needs_authkey; then
    use_authkey=true
  fi
  log "Tailnet login uses the pre-auth key: $use_authkey"

  # No --advertise-tags: the tag comes from the tagged pre-auth key. Headscale
  # >= 0.28 rejects any advertised tags on pre-auth-key registrations.
  # --accept-dns=false keeps Docker's resolver: the orchestrator needs Docker
  # service names (wh-headscale) and never resolves MagicDNS names itself
  # (`tailscale ssh` resolves through tailscaled; proxies dial Tailnet IPs).
  local up_args=(
    --login-server="$TS_LOGIN_SERVER"
    --hostname="$TS_HOSTNAME"
    --accept-routes=false
    --accept-dns=false
  )
  while kill -0 "$TAILSCALED_PID" 2>/dev/null; do
    local args=("${up_args[@]}")
    if [ "$use_authkey" = true ]; then
      if [ -z "$TS_AUTHKEY" ]; then
        log "ERROR: Headscale rejected the saved identity and no pre-auth key is available"
        return 1
      fi
      args+=(--authkey="$TS_AUTHKEY")
    fi
    if timeout "$TS_UP_TIMEOUT" tailscale --socket="$TS_SOCKET" up "${args[@]}"; then
      for _ in $(seq 1 30); do
        local ip
        ip="$(ts ip -4 2>/dev/null | head -n1 || true)"
        if [ -n "$ip" ]; then
          log "Tailnet ready: $TS_HOSTNAME at $ip"
          echo "$ip" >"$WH_TAILNET_READY_FILE"
          return 0
        fi
        sleep 1
      done
      log "WARN: tailscale up succeeded but no IPv4 address appeared"
    else
      log "WARN: Tailnet join did not finish within ${TS_UP_TIMEOUT}s; retrying in 5s"
      if [ "$use_authkey" = false ] && [ "$(backend_state)" = NeedsLogin ]; then
        log "saved identity not accepted; logging in with the pre-auth key"
        use_authkey=true
      fi
    fi
    sleep 5
  done
  log "ERROR: tailscaled exited during Tailnet bootstrap"
  return 1
}

# This shell supervises tailscaled, the bootstrap and the server; tini (PID 1)
# reaps orphans such as `tailscale ssh` ProxyCommand descendants.
shutdown_children() {
  local status=$?
  trap - EXIT INT TERM
  local pids=("${SERVER_PID:-}" "${BOOTSTRAP_PID:-}" "$TAILSCALED_PID")
  local pid
  for pid in "${pids[@]}"; do
    [ -n "$pid" ] && kill -TERM "$pid" 2>/dev/null || true
  done
  for _ in $(seq 1 50); do
    local live=false
    for pid in "${pids[@]}"; do
      if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        live=true
      fi
    done
    [ "$live" = false ] && break
    sleep 0.1
  done
  for pid in "${pids[@]}"; do
    [ -n "$pid" ] || continue
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  exit "$status"
}

trap 'exit 143' TERM
trap 'exit 130' INT
trap shutdown_children EXIT

# Control-plane latency must not delay the API: the listeners bind 0.0.0.0 and
# become reachable on the Tailnet address as soon as the join completes.
bootstrap_tailnet &
BOOTSTRAP_PID=$!

log "starting wh-server serve"
wh-server serve &
SERVER_PID=$!

watched=("$SERVER_PID" "$TAILSCALED_PID" "$BOOTSTRAP_PID")
while :; do
  set +e
  wait -n -p EXITED_PID "${watched[@]}"
  status=$?
  set -e
  if [ "$EXITED_PID" = "$BOOTSTRAP_PID" ]; then
    BOOTSTRAP_PID=""
    if [ "$status" -eq 0 ]; then
      watched=("$SERVER_PID" "$TAILSCALED_PID")
      continue
    fi
    log "ERROR: Tailnet bootstrap failed (status $status); stopping wh-server"
    exit 1
  fi
  break
done

if [ "$EXITED_PID" = "$TAILSCALED_PID" ]; then
  log "ERROR: tailscaled exited (status $status); stopping wh-server"
  [ "$status" -ne 0 ] || status=1
else
  log "wh-server exited with status $status"
fi
exit "$status"
