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
usage() { echo "usage: start-wh.sh <sif> [--instance NAME] [--lease SETTINGS_JSON] [--pool]" >&2; exit 2; }

[ $# -ge 1 ] || usage
image="$1"; shift
instance=""
lease_settings=""
pool_flag=0
while [ $# -gt 0 ]; do
  case "$1" in
    --instance) [ $# -ge 2 ] || usage; instance="$2"; shift 2 ;;
    --lease) [ $# -ge 2 ] || usage; lease_settings="$2"; shift 2 ;;
    --pool) pool_flag=1; shift ;;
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
plan="$(python3 - "$config_dir" "$lease_settings" "$host_has_gpus" "${CUDA_VISIBLE_DEVICES-}" "${CUDA_VISIBLE_DEVICES+set}" "$pool_flag" <<'PY'
import json
import os
import re
import sys
from pathlib import Path

config_dir, lease_settings, host_has_gpus, env_cuda, env_cuda_set, pool_flag = sys.argv[1:]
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

def runtime(data, source):
    """`runtime`: an absolute path to apptainer/singularity (systemd units have a
    minimal PATH) or one of those names to look up on PATH."""
    value = text(data, "runtime", source)
    if value in ("apptainer", "singularity"):
        return value
    if not os.path.isabs(value) or os.path.basename(value) not in ("apptainer", "singularity") \
            or not os.access(value, os.X_OK):
        fail(f"{source}: runtime must be apptainer, singularity or an absolute path to one: {value!r}")
    return value



STORAGE_NAME = r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}"


def storages(value, source, *, pool=False):
    """Shares → /data/<name>, local disks (`local: true`) → /local/<name>, and at most
    one `{"cache": "<path>"}` entry: a directory inside one of those mounts that the
    worker home's ~/.cache links to (the entrypoint creates it).
    In pool mode, local disks and cache entries are skipped so only network storages mount."""
    if not isinstance(value, list):
        fail(f"{source}: storages must be a list of {{name, host_path}}")
    seen = set()
    cache = None
    for entry in value:
        if not isinstance(entry, dict):
            fail(f"{source}: storages must be a list of {{name, host_path}}")
        if "cache" in entry:
            if pool:
                continue
            if cache is not None or set(entry) != {"cache"}:
                fail(f'{source}: at most one cache entry, exactly {{"cache": "/data/<name>/<dir>"}}')
            cache = text(entry, "cache", source)
            continue
        name = text(entry, "name", source, STORAGE_NAME)
        host_path = text(entry, "host_path", source)
        local = entry.get("local", False)
        if not isinstance(local, bool):
            fail(f"{source}: storage {name}: local must be true or false")
        if pool and local:
            continue
        root = "/local" if local else "/data"
        if (root, name) in seen:
            fail(f"{source}: duplicate {'local disk' if local else 'storage'} name {name}")
        seen.add((root, name))
        if not os.path.isabs(host_path) or any(c in host_path for c in ":,"):
            fail(f"{source}: storage {name}: host_path must be absolute without ':' or ','")
        resolved = os.path.realpath(host_path)
        if not os.path.isdir(resolved) or any(c in resolved for c in ":,"):
            fail(f"{source}: storage {name}: not a usable directory: {host_path}")
        print(f"BIND\t{resolved}:{root}/{name}")
        if local:
            print(f"LOCAL\t{name}")
    if cache is not None and not pool:
        parts = cache.split("/")
        mounted = len(parts) >= 3 and parts[0] == "" and (f"/{parts[1]}", parts[2]) in seen
        if not mounted or os.path.normpath(cache) != cache or any(c in cache for c in ":,"):
            fail(f"{source}: cache must be a normalized path inside a configured /data/<name> "
                 f"or /local/<name>: {cache!r}")
        print(f"CACHE\t{cache}")


def home_mounts(value, source, home):
    """Names of directories directly in the host home, bound at <container home>/<name>.
    Hidden entries (.ssh, .config, ...) are never mounted."""
    if not isinstance(value, list):
        fail(f"{source}: home_mounts must be a list of folder names")
    real_home = os.path.realpath(home)
    secrets = [os.path.join(real_home, ".ssh"), os.path.join(real_home, ".config")]
    for name in value:
        if not isinstance(name, str) or not name or name.startswith(".") or "/" in name \
                or any(c in name for c in ":,\t\n\r\0"):
            fail(f"{source}: home_mounts: invalid folder name {name!r}")
        resolved = os.path.realpath(os.path.join(home, name))
        if not os.path.isdir(resolved) or any(c in resolved for c in ":,"):
            fail(f"{source}: home_mounts: {name} is not a directory in {home}")
        if any(resolved == s or resolved.startswith(s + "/") or s.startswith(resolved + "/") for s in secrets):
            fail(f"{source}: home_mounts: {name} would expose ~/.ssh or ~/.config")
        print(f"HOME_MOUNT\t{resolved}:{name}")


def overlay_size(data, source):
    value = data.get("overlay_size_mb", 20480)
    if type(value) is not int or value < 64:
        fail(f"{source}: overlay_size_mb must be an integer >= 64")
    return value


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
        print(f"RUNTIME\t{runtime(s, source)}")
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
    if c.get("runtime") is not None:
        print(f"RUNTIME\t{runtime(c, source)}")
    is_pool = pool_flag == "1" or c.get("pool") is True
    print(f"POOL\t{1 if is_pool else 0}")
    print(f"NV\t{host_has_gpus}")
    if not is_pool and c.get("home_mounts") is not None:
        home_mounts(c["home_mounts"], source, os.environ["HOME"])
    print(f"OVERLAY_SIZE_MB\t{overlay_size(c, source)}")
    overlay = c.get("overlay", "auto")
    if overlay not in ("auto", "dir", "image", "tmpfs"):
        fail(f"{source}: overlay must be auto, dir, image or tmpfs")
    print(f"OVERLAY\t{overlay}")
    if storages_file.exists():
        storages(load(storages_file, str(storages_file)), str(storages_file), pool=is_pool)
PY
)"

declare -A cfg=()
binds=()
home_binds=()
local_names=()
home_names=()
while IFS=$'\t' read -r key value; do
  [ -n "$key" ] || continue
  case "$key" in
    BIND) binds+=("$value") ;;
    LOCAL) local_names+=("$value") ;;
    HOME_MOUNT) home_binds+=("${value%%:*}"); home_names+=("${value#*:}") ;;
    *) cfg["$key"]="$value" ;;
  esac
done <<<"$plan"
join_names() { local IFS=,; echo "$*"; }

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
# --fakeroot gives tailscaled root inside a user namespace, and the SSH user
# is then the image's own root: Tailscale SSH refuses any uid-0 account for
# autogroup:nonroot, so the host user's name cannot be mapped to uid 0, and
# the worker tag's SSH rule also allows "root" (CONTRACTS §8). Container uid 0
# is mapped to the invoking host uid (and gid 0 to its primary gid), so files
# jobs write on bind mounts stay owned by the host user. SUID installations
# need none of this and launch as the host user directly.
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

privilege="$(runtime_privilege)"
fakeroot=0
case "${WH_FAKEROOT:-}" in
  1|true|yes|on) fakeroot=1; log "fakeroot: on (WH_FAKEROOT=$WH_FAKEROOT)" ;;
  0|false|no|off) log "fakeroot: off (WH_FAKEROOT=$WH_FAKEROOT)" ;;
  "")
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

# Persistent writable root filesystem, so system-level installs survive
# restarts (leases are one-shot and get none):
#   dir    rootless runtime (with or without --fakeroot): an overlay directory
#          <state>/overlay, mounted with the kernel's unprivileged overlayfs
#          (Linux >= 5.11) or fuse-overlayfs.
#   image  SUID runtime: an ext3 image <state>/overlay.img of overlay_size_mb
#          MiB, created once with `<runtime> overlay create` (sparse when the
#          runtime supports --sparse) and reused. Without root inside, jobs
#          can write only what the host user could (apt cannot install).
#   tmpfs  anything else: --writable-tmpfs, changes are lost on restart.
# worker.json `overlay` (auto|dir|image|tmpfs) forces a kind.

# True for Apptainer (SingularityCE 3.x cannot use overlay directories
# unprivileged) when the kernel mounts overlayfs in a user namespace
# (Linux >= 5.11) or fuse-overlayfs is available.
dir_overlay_supported() {
  local buildcfg release major minor libexec
  buildcfg="$("$runtime" buildcfg 2>/dev/null)" || return 1
  grep -q '^PACKAGE_NAME=apptainer$' <<<"$buildcfg" || return 1
  release="$(uname -r)"
  major="${release%%.*}"; minor="${release#*.}"; minor="${minor%%[!0-9]*}"
  if [[ "$major" =~ ^[0-9]+$ ]] && [[ "$minor" =~ ^[0-9]+$ ]] \
    && (( major > 5 || (major == 5 && minor >= 11) )); then
    return 0
  fi
  command -v fuse-overlayfs >/dev/null 2>&1 && return 0
  libexec="$(sed -n 's/^LIBEXECDIR=//p' <<<"$buildcfg" | head -n1)"
  [ -n "$libexec" ] && [ -x "$libexec/apptainer/bin/fuse-overlayfs" ]
}

overlay_kind=none
overlay_size_mb=""
if [ -z "$lease_settings" ]; then
  case "${cfg[OVERLAY]}" in
    auto)
      if [ "$privilege" = rootless ] && dir_overlay_supported; then
        overlay_kind=dir
      elif [ "$privilege" = suid ] || [ "$privilege" = root ]; then
        overlay_kind=image
      else
        overlay_kind=tmpfs
        log "overlay: tmpfs, system-level changes are lost on restart ($runtime runtime is $privilege$([ "$privilege" = rootless ] && echo ', no unprivileged overlayfs (kernel < 5.11) or fuse-overlayfs'))"
      fi
      ;;
    *) overlay_kind="${cfg[OVERLAY]}" ;;
  esac
  case "$overlay_kind" in
    dir)
      mkdir -p "$wh_dir/overlay"
      log "overlay: dir $wh_dir/overlay"
      ;;
    image)
      overlay_image="$wh_dir/overlay.img"
      if [ ! -f "$overlay_image" ]; then
        create=(overlay create --size "${cfg[OVERLAY_SIZE_MB]}")
        if "$runtime" overlay create --help 2>/dev/null | grep -q -- '--sparse'; then
          create+=(--sparse)
        fi
        log "overlay: creating ${cfg[OVERLAY_SIZE_MB]} MiB ext3 image $overlay_image"
        "$runtime" "${create[@]}" "$overlay_image.tmp" || { rm -f "$overlay_image.tmp"; die "cannot create overlay image $overlay_image"; }
        mv -f "$overlay_image.tmp" "$overlay_image"
      fi
      overlay_size_mb="$(( $(stat -c %s "$overlay_image") / 1048576 ))"
      log "overlay: image $overlay_image (${overlay_size_mb} MiB)"
      ;;
    tmpfs) [ "${cfg[OVERLAY]}" = auto ] || log "overlay: tmpfs (worker.json), system-level changes are lost on restart" ;;
  esac
fi

# The account Tailscale SSH logs in as. Under fakeroot that is root, whose
# home is /root.
if (( fakeroot )); then
  container_user=root
  container_home=/root
else
  container_user="$ssh_user"
  container_home="/home/$ssh_user"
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
  printf 'SSH_USER=%q\nUSER=%q\nLOGNAME=%q\n' "$container_user" "$container_user" "$container_user"
  # Reported by the daemon (CONTRACTS §5); the entrypoint links ~/.cache.
  printf 'WH_LOCAL_VOLUMES=%q\n' "$(join_names ${local_names[@]+"${local_names[@]}"})"
  printf 'WH_HOME_MOUNTS=%q\n' "$(join_names ${home_names[@]+"${home_names[@]}"})"
  printf 'WH_CACHE_TARGET=%q\n' "${cfg[CACHE]:-}"
  printf 'WH_OVERLAY_KIND=%q\nWH_OVERLAY_SIZE_MB=%q\n' "$overlay_kind" "$overlay_size_mb"
  if [ "${cfg[POOL]:-0}" = 1 ]; then
    printf 'WH_POOL_HOST_FILE=%q\n' "$container_wh_dir/pool-host.json"
  fi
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

# Every worker is contained: it sees its own home (<state>/home), its own
# /tmp and /var/tmp (<state>/work), the storages and local disks, and nothing
# else of the host: no host home (never ~/.ssh or ~/.config), no working
# directory, no hostfs or site-wide `bind path` entries. Personal workers may
# add chosen folders of the host home at <container home>/<name>.
mkdir -p "$wh_dir/work"
args=(--cleanenv --env-file "$env_file"
  --contain --no-mount=cwd,hostfs,bind-paths
  --home "$wh_dir/home:$container_home" --workdir "$wh_dir/work"
  --bind "$wh_dir:$container_wh_dir"
  --bind "${cfg[AUTHKEY_FILE]}:/etc/wh/authkey:ro")
if [ -r /etc/machine-id ]; then
  args+=(--bind /etc/machine-id:/etc/wh-host-machine-id:ro)
fi
if (( fakeroot )); then
  args=(--fakeroot "${args[@]}")
fi
case "$overlay_kind" in
  dir) args+=(--overlay "$wh_dir/overlay") ;;
  image) args+=(--overlay "$overlay_image") ;;
  tmpfs) args+=(--writable-tmpfs) ;;
esac
if [ -n "$lease_settings" ]; then
  args+=(--bind "${cfg[LEASE_TOKEN_FILE]}:/etc/wh/lease.token:ro")
fi
[ "${cfg[NV]}" = 1 ] && args+=(--nv)
for bind in ${binds[@]+"${binds[@]}"}; do
  args+=(--bind "$bind")
done
for i in ${home_binds[@]+"${!home_binds[@]}"}; do
  mkdir -p "$wh_dir/home/${home_names[$i]}"
  args+=(--bind "${home_binds[$i]}:$container_home/${home_names[$i]}")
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

watcher_pid=""
stop_watcher() {
  if [ -n "$watcher_pid" ] && kill -0 "$watcher_pid" 2>/dev/null; then
    kill "$watcher_pid" 2>/dev/null || true
    wait "$watcher_pid" 2>/dev/null || true
  fi
  watcher_pid=""
}

on_signal() {
  trap - TERM INT HUP
  log "stopping instance $instance"
  stop_instance
  stop_watcher
  exit 143
}
trap on_signal TERM INT HUP

log "starting instance $instance ($runtime, WH_DIR=$wh_dir)"
"$runtime" instance start "${args[@]}" "$image" "$instance"

if [ "${cfg[POOL]:-0}" = 1 ]; then
  inst_pid="$("$runtime" instance list "$instance" 2>/dev/null | awk -v name="$instance" '$1 == name && $2 ~ /^[0-9]+$/ { print $2; exit }')"
  if [ -n "$inst_pid" ] && [ -r "/proc/self/cgroup" ] && [ -r "/proc/$inst_pid/cgroup" ]; then
    unit_cg="$(awk -F: '$1 == "0" { print $3; exit }' /proc/self/cgroup)"
    inst_cg="$(awk -F: '$1 == "0" { print $3; exit }' "/proc/$inst_pid/cgroup")"
    unit_norm="${unit_cg%/}"
    inst_norm="${inst_cg%/}"
    if [ -n "$unit_norm" ] && [ "$inst_norm" != "$unit_norm" ] && [[ "$inst_norm" != "$unit_norm"/* ]]; then
      stop_instance
      die "pool instance $instance (pid $inst_pid) started in cgroup '$inst_cg' outside unit cgroup '$unit_cg'; MemoryMax and activity isolation require Apptainer >= 1.4 or --fakeroot"
    fi
  fi
  watch_script="${WH_POOL_WATCH_SCRIPT:-$(dirname "$0")/wh-pool-watch.py}"
  if [ -f "$watch_script" ]; then
    if [ -n "$inst_pid" ]; then
      python3 "$watch_script" "$wh_dir/pool-host.json" --instance-pid "$inst_pid" &
    else
      python3 "$watch_script" "$wh_dir/pool-host.json" &
    fi
    watcher_pid=$!
    log "started pool activity watcher (pid $watcher_pid)"
  else
    log "WARNING: pool watcher script not found at $watch_script"
  fi
fi

while instance_running; do
  sleep "$supervise_interval" &
  wait $! || true
done
stop_watcher
if [ -e "$wh_dir/stop-requested" ]; then
  log "instance $instance stopped at the orchestrator's request"
  exit 0
fi
die "instance $instance exited"

