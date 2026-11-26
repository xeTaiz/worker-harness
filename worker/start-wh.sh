#!/usr/bin/env bash
# Launch one worker as an Apptainer/Singularity instance and supervise it.
#
#   start-wh.sh <sif> [--instance NAME] [--lease SETTINGS_JSON]
#
# Persistent mode reads ~/.config/wh-worker/worker.json
#   {worker_id, worker_name, display_name?, registration_url, login_server,
#    authkey_file}
# (the Tailnet tag comes from the tagged pre-auth key, never from the worker)
# and storages from ~/.config/wh-worker/storages.json [{name, host_path}].
# `worker_name` is the server-generated DNS-safe hostname: it becomes the
# Tailnet hostname and the default instance name; `display_name` is only shown.
# Lease mode reads SETTINGS_JSON (see read_settings below); its state lives in
# <dir of SETTINGS_JSON>/runtime so every lease is isolated.
#
# `instance start` always runs the container in its own PID namespace (we
# never pass --no-init), so stopping the instance ends every process in it
# and releases the image's loop device. The script exits 0 only when the
# orchestrator asked the worker to stop; any other instance exit is a failure.
set -euo pipefail
umask 077

log() { echo "[start-wh] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }
usage() { echo "usage: start-wh.sh <sif> [--instance NAME] [--lease SETTINGS_JSON]" >&2; exit 2; }

[ $# -ge 1 ] || usage
image="$1"; shift
instance=""
lease_settings=""
while [ $# -gt 0 ]; do
  case "$1" in
    --instance) [ $# -ge 2 ] || usage; instance="$2"; shift 2 ;;
    --lease) [ $# -ge 2 ] || usage; lease_settings="$2"; shift 2 ;;
    *) usage ;;
  esac
done
[ -f "$image" ] || die "image not found: $image"

config_dir="${WH_CONFIG_DIR:-$HOME/.config/wh-worker}"
state_root="${WH_STATE_DIR:-$HOME/.local/share/wh-worker/state}"
supervise_interval="${WH_SUPERVISE_INTERVAL:-5}"
container_wh_dir=/var/lib/wh
host_has_gpus=0
if command -v nvidia-smi >/dev/null 2>&1 && nvidia-smi -L 2>/dev/null | grep -q '^GPU '; then
  host_has_gpus=1
fi

# Validate the JSON inputs once and emit tab-separated `KEY<TAB>VALUE` lines;
# values never contain tabs, newlines or bind delimiters.
plan="$(python3 - "$config_dir" "$lease_settings" "$host_has_gpus" "${CUDA_VISIBLE_DEVICES-}" "${CUDA_VISIBLE_DEVICES+set}" <<'PY'
import json
import os
import re
import sys
from pathlib import Path

config_dir, lease_settings, host_has_gpus, env_cuda, env_cuda_set = sys.argv[1:]
URL = r"https?://[^\s]+"
HOSTNAME = r"[A-Za-z0-9][A-Za-z0-9-]{0,62}"
LEASE_ID = r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}"
WORKER_ID = r"[A-Za-z0-9_-]{1,80}"


def fail(message):
    print(f"[start-wh] ERROR: {message}", file=sys.stderr)
    sys.exit(1)


def text(data, key, source, pattern=None):
    value = data.get(key)
    if not isinstance(value, str) or not value or any(c in value for c in "\t\n\r\0"):
        fail(f"{source}: {key} must be a non-empty single-line string")
    if pattern and not re.fullmatch(pattern, value):
        fail(f"{source}: invalid {key}: {value!r}")
    return value


def host_file(data, key, source):
    path = text(data, key, source)
    if not os.path.isabs(path) or any(c in path for c in ":,") or not os.path.isfile(path):
        fail(f"{source}: {key} must be an existing absolute file path without ':' or ','")
    return path


def storages(value, source):
    if not isinstance(value, list):
        fail(f"{source}: storages must be a list of {{name, host_path}}")
    seen = set()
    for entry in value:
        if not isinstance(entry, dict):
            fail(f"{source}: storages must be a list of {{name, host_path}}")
        name = text(entry, "name", source, r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
        host_path = text(entry, "host_path", source)
        if name in seen:
            fail(f"{source}: duplicate storage name {name}")
        seen.add(name)
        if not os.path.isabs(host_path) or any(c in host_path for c in ":,"):
            fail(f"{source}: storage {name}: host_path must be absolute without ':' or ','")
        resolved = os.path.realpath(host_path)
        if not os.path.isdir(resolved) or any(c in resolved for c in ":,"):
            fail(f"{source}: storage {name}: not a usable directory: {host_path}")
        print(f"BIND\t{resolved}:/data/{name}")


def load(path, source):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError) as error:
        fail(f"cannot read {source}: {error}")


storages_file = Path(config_dir) / "storages.json"
if lease_settings:
    source = lease_settings
    s = load(lease_settings, source)
    if not isinstance(s, dict):
        fail(f"{source}: must be an object")
    lease_id = text(s, "lease_id", source, LEASE_ID)
    walltime = s.get("walltime_seconds")
    if type(walltime) is not int or walltime <= 0:
        fail(f"{source}: walltime_seconds must be a positive integer")
    gpu_count = s.get("gpu_count", 0)
    if type(gpu_count) is not int or gpu_count < 0:
        fail(f"{source}: gpu_count must be a non-negative integer")
    print(f"LEASE_ID\t{lease_id}")
    print(f"WORKER_NAME\t{text(s, 'worker_name', source, HOSTNAME)}")
    if s.get("worker_id") is not None:
        print(f"WORKER_ID\t{text(s, 'worker_id', source, WORKER_ID)}")
    print(f"GPU_COUNT\t{gpu_count}")
    print(f"REGISTRATION_URL\t{text(s, 'registration_url', source, URL)}")
    print(f"LOGIN_SERVER\t{text(s, 'login_server', source, URL)}")
    print(f"AUTHKEY_FILE\t{host_file(s, 'authkey_file', source)}")
    print(f"LEASE_TOKEN_FILE\t{host_file(s, 'lease_token_file', source)}")
    if s.get("runtime") is not None:
        print(f"RUNTIME\t{text(s, 'runtime', source, 'apptainer|singularity')}")
    if "cuda_visible_devices" in s:
        visible = s["cuda_visible_devices"]
        if not isinstance(visible, str):
            fail(f"{source}: cuda_visible_devices must be a string")
    else:
        visible = env_cuda if gpu_count > 0 and env_cuda_set else ""
    if gpu_count > 0 and not visible:
        fail(f"{source}: GPU lease without cuda_visible_devices or CUDA_VISIBLE_DEVICES")
    if not re.fullmatch(r"[A-Za-z0-9_,-]*", visible):
        fail(f"{source}: invalid cuda_visible_devices")
    print(f"VISIBLE_GPUS\t{visible if gpu_count > 0 else ''}")
    print(f"NV\t{1 if gpu_count > 0 else 0}")
    print(f"WH_DIR\t{Path(lease_settings).resolve().parent / 'runtime'}")
    if "storages" in s:
        storages(s["storages"], source)
    elif storages_file.exists():
        storages(load(storages_file, str(storages_file)), str(storages_file))
else:
    source = str(Path(config_dir) / "worker.json")
    c = load(source, source)
    if not isinstance(c, dict):
        fail(f"{source}: must be an object")
    print(f"WORKER_ID\t{text(c, 'worker_id', source, WORKER_ID)}")
    print(f"WORKER_NAME\t{text(c, 'worker_name', source, HOSTNAME)}")
    if c.get("display_name") is not None:
        print(f"DISPLAY_NAME\t{text(c, 'display_name', source)}")
    print(f"REGISTRATION_URL\t{text(c, 'registration_url', source, URL)}")
    print(f"LOGIN_SERVER\t{text(c, 'login_server', source, URL)}")
    print(f"AUTHKEY_FILE\t{host_file(c, 'authkey_file', source)}")
    print(f"NV\t{host_has_gpus}")
    if storages_file.exists():
        storages(load(storages_file, str(storages_file)), str(storages_file))
PY
)"

declare -A cfg=()
binds=()
while IFS=$'\t' read -r key value; do
  [ -n "$key" ] || continue
  if [ "$key" = BIND ]; then binds+=("$value"); else cfg["$key"]="$value"; fi
done <<<"$plan"

instance="${instance:-${cfg[WORKER_NAME]}}"
if [ -n "$lease_settings" ]; then
  wh_dir="${cfg[WH_DIR]}"
else
  wh_dir="$state_root/$instance"
fi
[[ "$instance" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$ ]] || die "invalid instance name: $instance"

runtime="${WH_RUNTIME:-${cfg[RUNTIME]:-}}"
if [ -z "$runtime" ]; then
  if command -v apptainer >/dev/null 2>&1; then runtime=apptainer
  elif command -v singularity >/dev/null 2>&1; then runtime=singularity
  else die "need apptainer or singularity on PATH"; fi
fi
command -v "$runtime" >/dev/null 2>&1 || die "runtime not found: $runtime"

# `instance start` runs the image's %startscript, not its runscript. An image
# converted from the OCI image (docker://...) has an empty startscript: the
# instance would sit there without ever joining the Tailnet or registering.
startscript="$("$runtime" inspect --startscript "$image" 2>/dev/null)" \
  || die "cannot inspect $image with $runtime"
if ! grep -q 'wh-entrypoint' <<<"$startscript"; then
  die "$image has no startscript that runs wh-entrypoint; build the worker SIF from worker/image/Singularity.def (worker/image/build-sif.sh) or set WH_WORKER_IMAGE to its oras:// reference"
fi

mkdir -p "$wh_dir/home"
rm -f "$wh_dir/stop-requested"
ssh_user="$(id -un)"
ssh_uid="$(id -u)"

# Tailscale SSH switches credentials (setgroups/setgid/setuid) to the SSH
# user. On a rootless runtime (no setuid starter) the container has no
# CAP_SETGID, so every session fails with "operation not permitted".
# --fakeroot gives tailscaled root inside a user namespace; the SSH user's
# name is then mapped to uid/gid 0 in a generated /etc/passwd and /etc/group.
# Container uid 0 is mapped to the invoking host uid (and gid 0 to its primary
# gid), so files jobs write on bind mounts stay owned by the host user. SUID
# installations need none of this and launch as the host user directly.
#   WH_FAKEROOT=1|0 forces the choice; otherwise --fakeroot is used when the
#   runtime is rootless and the user has subordinate UID and GID ranges.
#   WH_SUBUID_FILE/WH_SUBGID_FILE default to /etc/subuid and /etc/subgid.

# Prints "root", "suid", "rootless" or "unknown".
runtime_privilege() {
  local buildcfg suid_install libexec conf dir
  [ "$ssh_uid" -ne 0 ] || { echo root; return; }
  buildcfg="$("$runtime" buildcfg 2>/dev/null)" || { echo unknown; return; }
  suid_install="$(sed -n 's/^[A-Z]*_SUID_INSTALL=//p' <<<"$buildcfg" | head -n1)"
  libexec="$(sed -n 's/^LIBEXECDIR=//p' <<<"$buildcfg" | head -n1)"
  conf="$(sed -n 's/^[A-Z]*_CONF_FILE=//p' <<<"$buildcfg" | head -n1)"
  case "$suid_install" in
    0) ;;
    1)
      for dir in apptainer singularity; do
        if [ -u "$libexec/$dir/bin/starter-suid" ]; then
          # An administrator can disable the setuid starter at run time.
          if [ -n "$conf" ] && [ -r "$conf" ] \
            && grep -Eiq '^[[:space:]]*allow setuid[[:space:]]*=[[:space:]]*no' "$conf"; then
            echo rootless; return
          fi
          echo suid; return
        fi
      done
      ;;
    *) echo unknown; return ;;
  esac
  echo rootless
}

# True when the user (by name or uid) has a non-empty range in the file.
has_subordinate_range() {
  [ -r "$1" ] && awk -F: -v name="$ssh_user" -v uid="$ssh_uid" \
    '($1 == name || $1 == uid) && $3 > 0 { found = 1 } END { exit !found }' "$1"
}

fakeroot=0
case "${WH_FAKEROOT:-}" in
  1|true|yes|on) fakeroot=1; log "fakeroot: on (WH_FAKEROOT=$WH_FAKEROOT)" ;;
  0|false|no|off) log "fakeroot: off (WH_FAKEROOT=$WH_FAKEROOT)" ;;
  "")
    privilege="$(runtime_privilege)"
    if [ "$privilege" != rootless ]; then
      log "fakeroot: off ($runtime runtime is $privilege)"
    elif has_subordinate_range "${WH_SUBUID_FILE:-/etc/subuid}" \
      && has_subordinate_range "${WH_SUBGID_FILE:-/etc/subgid}"; then
      fakeroot=1
      log "fakeroot: on ($runtime runtime is rootless; $ssh_user has subordinate UID/GID ranges)"
    else
      log "fakeroot: off ($runtime runtime is rootless but $ssh_user has no subordinate UID/GID ranges; Tailscale SSH may fail, set WH_FAKEROOT=1 to force)"
    fi
    ;;
  *) die "WH_FAKEROOT must be 1 or 0" ;;
esac

if (( fakeroot )); then
  # Lease mode binds the home explicitly; otherwise --fakeroot mounts the host
  # home at /root.
  if [ -n "$lease_settings" ]; then ssh_home="/home/$ssh_user"; else ssh_home=/root; fi
  mkdir -p "$wh_dir/etc"
  image_passwd="$("$runtime" exec --cleanenv "$image" cat /etc/passwd)" \
    || die "cannot read /etc/passwd from $image"
  image_group="$("$runtime" exec --cleanenv "$image" cat /etc/group)" \
    || die "cannot read /etc/group from $image"
  python3 - "$wh_dir/etc" "$ssh_user" "$ssh_home" "$image_passwd" "$image_group" <<'PY' \
    || die "cannot generate passwd/group for fakeroot"
import os
import sys
from pathlib import Path

out, user, home, passwd, group = sys.argv[1:]

def entries(text, extra):
    lines = [line for line in text.splitlines() if line and line.split(":", 1)[0] != user]
    return "\n".join(lines + [extra]) + "\n"

for name, text, extra in (
    ("passwd", passwd, f"{user}:x:0:0:Worker Harness User:{home}:/bin/bash"),
    ("group", group, f"{user}:x:0:"),
):
    path = Path(out) / name
    path.write_text(entries(text, extra))
    os.chmod(path, 0o644)
PY
fi

# Env file instead of --env: values (GPU lists) may contain commas, which
# --env would split.
env_file="$wh_dir/container.env"
{
  printf 'WH_DIR=%q\n' "$container_wh_dir"
  printf 'WH_WORKER_NAME=%q\n' "${cfg[WORKER_NAME]}"
  [ -z "${cfg[WORKER_ID]:-}" ] || printf 'WH_WORKER_ID=%q\n' "${cfg[WORKER_ID]}"
  [ -z "${cfg[DISPLAY_NAME]:-}" ] || printf 'WH_DISPLAY_NAME=%q\n' "${cfg[DISPLAY_NAME]}"
  printf 'WH_REGISTRATION_URL=%q\n' "${cfg[REGISTRATION_URL]}"
  printf 'WH_LOGIN_SERVER=%q\n' "${cfg[LOGIN_SERVER]}"
  printf 'TS_AUTHKEY_FILE=%q\n' /etc/wh/authkey
  printf 'SSH_USER=%q\nUSER=%q\nLOGNAME=%q\n' "$ssh_user" "$ssh_user" "$ssh_user"
  if [ -n "$lease_settings" ]; then
    printf 'WH_LEASE_ID=%q\n' "${cfg[LEASE_ID]}"
    printf 'WH_LEASE_TOKEN_FILE=%q\n' /etc/wh/lease.token
    printf 'WH_LEASE_GPU_COUNT=%q\n' "${cfg[GPU_COUNT]}"
    printf 'WH_VISIBLE_GPUS=%q\n' "${cfg[VISIBLE_GPUS]}"
    printf 'CUDA_VISIBLE_DEVICES=%q\n' "${cfg[VISIBLE_GPUS]}"
    # Slurm and the installer number devices in PCI bus order (NVML order).
    printf 'CUDA_DEVICE_ORDER=PCI_BUS_ID\n'
  fi
} >"$env_file"

args=(--cleanenv --env-file "$env_file"
  --bind "$wh_dir:$container_wh_dir"
  --bind "${cfg[AUTHKEY_FILE]}:/etc/wh/authkey:ro")
if [ -r /etc/machine-id ]; then
  args+=(--bind /etc/machine-id:/etc/wh-host-machine-id:ro)
fi
if (( fakeroot )); then
  args=(--fakeroot "${args[@]}"
    --bind "$wh_dir/etc/passwd:/etc/passwd:ro"
    --bind "$wh_dir/etc/group:/etc/group:ro")
fi
if [ -n "$lease_settings" ]; then
  # Do not inherit the submit directory, host home or site-wide binds.
  args+=(--contain --no-mount=cwd,hostfs,bind-paths --home "$wh_dir/home:/home/$ssh_user"
    --bind "${cfg[LEASE_TOKEN_FILE]}:/etc/wh/lease.token:ro")
fi
[ "${cfg[NV]}" = 1 ] && args+=(--nv)
for bind in ${binds[@]+"${binds[@]}"}; do
  args+=(--bind "$bind")
done

instance_running() {
  "$runtime" instance list "$instance" 2>/dev/null \
    | awk -v name="$instance" '$1 == name { found = 1 } END { exit !found }'
}

stop_instance() {
  # SIGTERM lets the entrypoint shut down cleanly; --timeout force-kills the
  # PID namespace afterwards.
  "$runtime" instance stop --timeout "${WH_STOP_TIMEOUT:-30}" "$instance" >/dev/null 2>&1 || true
}

if instance_running; then
  log "stopping leftover instance $instance"
  stop_instance
fi

on_signal() {
  trap - TERM INT HUP
  log "stopping instance $instance"
  stop_instance
  exit 143
}
trap on_signal TERM INT HUP

log "starting instance $instance ($runtime, WH_DIR=$wh_dir)"
"$runtime" instance start "${args[@]}" "$image" "$instance"

while instance_running; do
  sleep "$supervise_interval" &
  wait $! || true
done
if [ -e "$wh_dir/stop-requested" ]; then
  log "instance $instance stopped at the orchestrator's request"
  exit 0
fi
die "instance $instance exited"
