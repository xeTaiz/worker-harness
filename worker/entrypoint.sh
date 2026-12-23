#!/bin/bash
# Worker container entrypoint: join the Tailnet (userspace tailscaled with
# Tailscale SSH), then supervise the worker daemon until it or we are stopped.
#
# Inputs (set by start-wh.sh): WH_DIR, WH_WORKER_NAME, WH_LOGIN_SERVER,
# WH_REGISTRATION_URL, TS_AUTHKEY or TS_AUTHKEY_FILE, optional WH_LEASE_ID,
# WH_LEASE_TOKEN_FILE, WH_WORKER_ID, WH_STORAGE_ROOTS, WH_CACHE_TARGET.
set -euo pipefail

log() { echo "[entrypoint] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }

export PATH="/usr/local/cuda/bin:/usr/local/nvidia/bin:${PATH}"
# --nv binds host-matched driver libraries here; --cleanenv drops the loader
# path Apptainer would otherwise set.
export LD_LIBRARY_PATH="/.singularity.d/libs${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
# Default PATH for Tailscale SSH sessions (jobs, probes) spawned by tailscaled.
export TAILSCALE_SSH_DEFAULT_PATH="${PATH}"

: "${WH_DIR:?WH_DIR is required}"
: "${WH_WORKER_NAME:?WH_WORKER_NAME is required}"
: "${WH_LOGIN_SERVER:?WH_LOGIN_SERVER is required}"
: "${WH_REGISTRATION_URL:?WH_REGISTRATION_URL is required}"
WH_DAEMON="${WH_DAEMON:-/usr/local/lib/wh/wh_worker_daemon.py}"
WH_LOCAL_DIR="${WH_LOCAL_DIR:-/local}"
WH_TS_WAIT_SECONDS="${WH_TS_WAIT_SECONDS:-30}"

TS_STATE_DIR="${WH_DIR}/tailscale/state"
TS_SOCKET="${WH_DIR}/tailscale/run/tailscaled.sock"
mkdir -p "$TS_STATE_DIR" "$(dirname "$TS_SOCKET")" "${WH_DIR}/harness"

# ~/.cache on a share (storages.json `{"cache": ...}`): the worker home keeps
# a symlink, the target directory is created. Without a target a symlink left
# by an earlier configuration is removed (its target is kept); an existing
# real ~/.cache directory is moved to ~/.cache.old once, never deleted.
cache_link="${HOME:?HOME is required}/.cache"
if [ -n "${WH_CACHE_TARGET:-}" ]; then
  mkdir -p "$WH_CACHE_TARGET" || die "cannot create cache directory $WH_CACHE_TARGET"
  if [ -d "$cache_link" ] && [ ! -L "$cache_link" ]; then
    if [ -e "$cache_link.old" ] || [ -L "$cache_link.old" ]; then
      log "WARNING: $cache_link is a directory and $cache_link.old exists; ~/.cache stays local"
    else
      mv "$cache_link" "$cache_link.old"
    fi
  fi
  if [ ! -e "$cache_link" ] || [ -L "$cache_link" ]; then
    ln -sfn "$WH_CACHE_TARGET" "$cache_link"
    log "~/.cache -> $WH_CACHE_TARGET"
  fi
elif [ -L "$cache_link" ]; then
  rm -f "$cache_link"
fi

# uv needs hard links, symlinks and no-overwrite rename, which the shared rclone
# mounts lack: keep its cache on a local disk when there is one. A disk can be
# full, or another user's .wh-uv-cache can block ours: skip it, never fail.
UV_CACHE_DIR=""
for dir in "$WH_LOCAL_DIR"/*; do
  candidate="${dir}/.wh-uv-cache/${WH_WORKER_NAME}"
  if [ -d "$dir" ] && mkdir -p "$candidate" 2>/dev/null && [ -w "$candidate" ]; then
    UV_CACHE_DIR="$candidate"
    break
  fi
done
if [ -z "$UV_CACHE_DIR" ]; then
  UV_CACHE_DIR="${WH_DIR}/cache/uv"
  mkdir -p "$UV_CACHE_DIR" || log "WARNING: cannot create uv cache $UV_CACHE_DIR"
fi
export UV_CACHE_DIR

# Jobs run in Tailscale SSH sessions, which inherit only TAILSCALE_SSH_DEFAULT_PATH.
# wh_runner merges worker-env.json into every job's environment (job env.json
# wins); worker-env.sh carries the same variables for shells to source.
# session-env.sh is only for wh-session: the GPUs of a lease. Jobs must not get
# them from here, the orchestrator names each job's GPUs by UUID.
python3 - "${WH_DIR}/harness" <<'PY'
import json, os, shlex, sys
env = {key: os.environ[key] for key in ("PATH", "LD_LIBRARY_PATH", "UV_CACHE_DIR")}
gpus = {key: os.environ[key] for key in ("CUDA_VISIBLE_DEVICES", "CUDA_DEVICE_ORDER") if key in os.environ}
def exports(variables):
    return "".join(f"export {key}={shlex.quote(value)}\n" for key, value in variables.items())
for name, content in (
    ("worker-env.json", json.dumps(env)), ("worker-env.sh", exports(env)), ("session-env.sh", exports(gpus)),
):
    path = os.path.join(sys.argv[1], name)
    with open(path + ".tmp", "w") as f:
        f.write(content)
    os.replace(path + ".tmp", path)
PY
uv cache prune >/dev/null 2>&1 &

authkey="${TS_AUTHKEY:-}"
if [ -z "$authkey" ] && [ -n "${TS_AUTHKEY_FILE:-}" ] && [ -r "$TS_AUTHKEY_FILE" ]; then
  authkey="$(tr -d '[:space:]' <"$TS_AUTHKEY_FILE")"
fi
unset TS_AUTHKEY

tailscaled_pid=""
daemon_pid=""
shutdown() {
  trap - TERM INT HUP
  if [ -n "$daemon_pid" ]; then kill -TERM "$daemon_pid" 2>/dev/null || true; fi
  if [ -n "$tailscaled_pid" ]; then kill -TERM "$tailscaled_pid" 2>/dev/null || true; fi
}
trap 'shutdown; exit 143' TERM INT HUP

free_port() {
  python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

# Parallel instances share the host loopback, so the proxy port is picked per start.
proxy_port="${WH_TS_PROXY_PORT:-$(free_port)}"
log "starting userspace tailscaled (HTTP proxy 127.0.0.1:${proxy_port})"
tailscaled \
  --statedir="$TS_STATE_DIR" \
  --state="${TS_STATE_DIR}/tailscaled.state" \
  --socket="$TS_SOCKET" \
  --tun=userspace-networking \
  --outbound-http-proxy-listen="127.0.0.1:${proxy_port}" &
tailscaled_pid=$!

backend_state() {
  { tailscale --socket="$TS_SOCKET" status --json 2>/dev/null || true; } \
    | sed -n 's/.*"BackendState": *"\([A-Za-z]*\)".*/\1/p' | head -n1
}

# Passing --authkey re-registers a node whose saved identity is still valid:
# a reusable key then creates a new node per restart and a spent single-use
# key logs it out. Use the key only when the backend needs a login.
state=""
for _ in $(seq 1 "$WH_TS_WAIT_SECONDS"); do
  state="$(backend_state)"
  case "$state" in
    NeedsLogin|Running|Stopped|NeedsMachineAuth) break ;;
  esac
  kill -0 "$tailscaled_pid" 2>/dev/null || die "tailscaled exited during startup"
  sleep 1
done
[ -n "$state" ] || die "tailscaled did not report a backend state"

# No --advertise-tags: the tag comes from the tagged pre-auth key. Headscale
# >= 0.28 rejects any advertised tags on pre-auth-key registrations.
up_args=(
  # This tailscaled state is exclusively ours; --reset makes restarts
  # idempotent when a partial `up` persisted other flags.
  --reset
  --login-server="$WH_LOGIN_SERVER"
  --hostname="$WH_WORKER_NAME"
  --accept-routes=false
  --ssh
)
if [ "$state" = NeedsLogin ]; then
  [ -n "$authkey" ] || die "Tailnet login required but no TS_AUTHKEY/TS_AUTHKEY_FILE given"
  up_args+=(--authkey="$authkey")
fi
log "joining Tailnet as ${WH_WORKER_NAME} (backend ${state}, auth key: $([ "$state" = NeedsLogin ] && echo yes || echo no))"
tailscale --socket="$TS_SOCKET" up "${up_args[@]}"

export WH_PROXY="http://127.0.0.1:${proxy_port}"
export TS_SOCKET WH_DIR
log "starting worker daemon"
python3 "$WH_DAEMON" &
daemon_pid=$!
# The worker needs both. Jobs are detached and go on: start-wh.sh restarts the
# container when none is left. Not with `wait -n`: in bash 5.2 it misses a process that
# ended before the call.
while kill -0 "$daemon_pid" 2>/dev/null && kill -0 "$tailscaled_pid" 2>/dev/null; do
  sleep "${WH_POLL_SECONDS:-2}" &
  wait $! || true
done
status=0
if kill -0 "$daemon_pid" 2>/dev/null; then
  wait "$tailscaled_pid" || status=$?
  tailscaled_pid=""
  log "tailscaled exited with status ${status}"
  if [ "$status" = 0 ]; then status=1; fi
else
  wait "$daemon_pid" || status=$?
  daemon_pid=""
  log "worker daemon exited with status ${status}"
fi
shutdown
wait "${daemon_pid:-$tailscaled_pid}" 2>/dev/null || true
exit "$status"
