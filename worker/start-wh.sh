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
# orchestrator asked the worker to stop; any other end of the worker is a failure.
#
# A persistent worker that runs the installed image also performs updates that
# an admin requests (see "Updates" below and worker-update.sh, which describes
# the files).
set -euo pipefail
umask 077

log() { echo "[start-wh] $*" >&2; }
die() {
  log "ERROR: $*"
  [ -z "${trial:-}" ] || reject_trial "$*"
  exit 1
}
usage() { echo "usage: start-wh.sh <sif> [--instance NAME] [--lease SETTINGS_JSON] [--pool]" >&2; exit 2; }

[ $# -ge 1 ] || usage
image="$1"; shift
launcher_args=("$@")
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

instance_running() {
  "$runtime" instance list "$instance" 2>/dev/null \
    | awk -v name="$instance" '$1 == name { found = 1 } END { exit !found }'
}

stop_instance() {
  # SIGTERM lets the entrypoint shut down cleanly; --timeout force-kills the
  # PID namespace afterwards.
  "$runtime" instance stop --timeout "${WH_STOP_TIMEOUT:-30}" "$instance" >/dev/null 2>&1 || true
}

watcher_pid=""
stop_watcher() {
  if [ -n "$watcher_pid" ] && kill -0 "$watcher_pid" 2>/dev/null; then
    kill "$watcher_pid" 2>/dev/null || true
    wait "$watcher_pid" 2>/dev/null || true
  fi
  watcher_pid=""
}

# ── Updates: which release to start ──
# The unit starts the installed launcher and image. That launcher only selects the
# release of this worker (see worker-update.sh) and continues with the launcher and
# image in it. All workers of the host depend on this part of the installed file, so
# it comes before everything that depends on the configuration. A release on trial
# runs it too, which proves it before the release gets installed. If a trial fails in
# any way, also by a kill or a reboot, the next start selects the accepted release.
share_dir="$HOME/.local/share/wh-worker"
update_lib="$(dirname "$0")/worker-update.sh"
updates=0
trial=""

# Sets `uptime` in seconds. It goes on while the host is suspended, and changes of the
# clock do not affect it.
read_uptime() {
  read -r uptime _ </proc/uptime
  uptime="${uptime%%.*}"
}

configured_name() {
  python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["worker_name"])' "$config_dir/worker.json" 2>/dev/null
}

# Sets `trial` and `image` if this is the launcher on trial. Otherwise it settles an
# interrupted update and continues with the launcher of the accepted release.
select_release() {
  local state="" id="" result_id result_status _ on_trial=0
  mkdir -p "$releases" && renew_status || return 1
  [ ! -f "$releases/trial" ] || read -r state id <"$releases/trial" || true
  if is_release "$id" && is_release current; then
    [ ! "$0" -ef "$releases/$id/start-wh.sh" ] || on_trial=1
    if (( on_trial )) && [[ "$state" == pending || "$state" == selected ]] && write_trial running "$id"; then
      log "update $id: starting the new image"
      trial="$id"
      image="$releases/$id/wh-worker.sif"
      return
    elif (( ! on_trial )) && [ "$state" = pending ] && write_trial selected "$id"; then
      exec bash "$releases/$id/start-wh.sh" "$image" ${launcher_args[@]+"${launcher_args[@]}"}
    fi
  fi
  read -r result_id result_status _ <<<"$(last_result)"
  if [ -n "$state" ] && [ "$(readlink "$releases/current")" = "$id" ]; then
    record_result "$id" succeeded "the new image runs" || return 1
  elif [ "$result_status" = installing ] && [ "$result_id" != "$(script_update_id)" ]; then
    # worker-update.sh repeats its own update.
    record_result "$result_id" failed "interrupted by a stop, a crash or a reboot; the previous image is started again" || return 1
  fi
  rm -f "$releases/trial"
  is_release current || locked adopt_installed || return 1
  delete_unused_releases
  exec bash "$releases/current/start-wh.sh" "$releases/$(readlink "$releases/current")/wh-worker.sif" \
    ${launcher_args[@]+"${launcher_args[@]}"}
}

start_installed() {
  exec bash "$share_dir/start-wh.sh" "$share_dir/images/wh-worker.sif" ${launcher_args[@]+"${launcher_args[@]}"}
}

# The new release failed: back to the accepted one, in this same process.
reject_trial() {
  local id="$trial"
  trial=""
  log "update $id failed: $1"
  record_result "$id" failed "$1; the previous image is started again" || true
  rm -f "$releases/trial"
  [ -z "${runtime:-}" ] || stop_instance
  stop_watcher
  start_installed
}

# The installed files come first: a kill in between leads back to the previous release,
# which every version of the installed launcher can start.
accept_trial() {
  if ! locked install_release "$releases/$trial" || ! set_current "$trial"; then
    locked install_release "$releases/current" || true
    die "cannot install the new files"
  fi
  record_result "$trial" succeeded "the new image runs" || log "WARNING: cannot record the result"
  rm -f "$releases/trial"
  log "update $trial succeeded"
  trial=""
  delete_unused_releases || true
}

if [ -z "$lease_settings" ] && [ -f "$update_lib" ] && name="${instance:-$(configured_name)}" \
  && [[ "$name" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$ ]]; then
  # shellcheck source=worker/install/worker-update.sh
  . "$update_lib"
  releases="$share_dir/images/releases/$name"
  case "$image" in
    "$share_dir/images/wh-worker.sif")
      if select_release; then
        updates=1
      else
        log "WARNING: cannot prepare updates in $releases; starting the installed image without them"
      fi
      ;;
    "$releases"/*) updates=1 ;;
  esac
fi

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
IMAGE_REF = r"[A-Za-z0-9][^\s]*"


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
    if c.get("image") is not None:
        print(f"IMAGE_REF\t{text(c, 'image', source, IMAGE_REF)}")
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
)" || die "the configuration is not usable"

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

# Jobs can write to $wh_dir, so the host never opens a file in it for writing and never
# follows a link in it. What it writes, it writes beside $wh_dir.
if instance_running; then
  log "stopping leftover instance $instance"
  stop_instance
  ! instance_running || die "cannot stop the leftover instance $instance"
fi

# The runtime mounts some directories in $wh_dir. A job can put something else there, for
# example a link that would bring other host files into the next container. No job runs
# until the start, so nothing changes any more after these checks.
is_replaced() { [ -L "$1" ] || { [ -e "$1" ] && [ ! -d "$1" ]; }; }

# move_away NAME: to a name beside $wh_dir, which no job can prepare or block. A rename
# does not follow a link.
move_away() {
  local target
  target="$wh_dir.replaced-${1//\//-}-$(date +%Y%m%d-%H%M%S)-$$"
  mv -T "$wh_dir/$1" "$target" || die "cannot move $wh_dir/$1 away; look at it on this host"
  log "WARNING: something else was in the place of $wh_dir/$1, possibly from a job. It is now $target, and the worker starts with a new one"
}

# discard NAME: remove a marker, whatever a job put in its place. This user cannot delete
# the files of other container users, but can rename their directory within $wh_dir.
discard() {
  local id
  rm -rf "${wh_dir:?}/$1" 2>/dev/null && return
  read -r id </proc/sys/kernel/random/uuid  # a job cannot guess the new name
  mv -T "$wh_dir/$1" "$wh_dir/.old-$id"
}

if is_replaced "$wh_dir/home"; then
  # Not moved away: with an empty home, the files of all users would seem to be lost.
  unit=wh-worker.service
  [ "${cfg[POOL]:-0}" != 1 ] || unit=wh-worker-pool.service
  die "$wh_dir/home is a link or a file, possibly made by a job, so the worker does not start. Repair on this host: cd $(printf %q "$wh_dir"); ls -la; rm home; mv -T <the real directory> home; systemctl --user restart $unit. To keep the files on another disk, move the whole $wh_dir and put a link in its place"
fi
for name in work work/tmp work/var_tmp; do
  ! is_replaced "$wh_dir/$name" || move_away "$name"
done
for name in stop-requested update-requested reported; do
  discard "$name" || log "WARNING: cannot remove $wh_dir/$name"
done
mkdir -p "$wh_dir/home"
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
      for name in overlay overlay/upper overlay/work; do
        ! is_replaced "$wh_dir/$name" || move_away "$name"
      done
      mkdir -p "$wh_dir/overlay"
      log "overlay: dir $wh_dir/overlay"
      ;;
    image)
      overlay_image="$wh_dir/overlay.img"
      if [ -L "$overlay_image" ] || { [ -e "$overlay_image" ] && [ ! -f "$overlay_image" ]; }; then
        move_away overlay.img
      fi
      if [ ! -f "$overlay_image" ]; then
        create=(overlay create --size "${cfg[OVERLAY_SIZE_MB]}")
        if "$runtime" overlay create --help 2>/dev/null | grep -q -- '--sparse'; then
          create+=(--sparse)
        fi
        log "overlay: creating ${cfg[OVERLAY_SIZE_MB]} MiB ext3 image $overlay_image"
        "$runtime" "${create[@]}" "$wh_dir.overlay.tmp" && mv -fT "$wh_dir.overlay.tmp" "$overlay_image" \
          || { rm -f "$wh_dir.overlay.tmp"; die "cannot create overlay image $overlay_image"; }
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

# Chosen folders of the host home. A job can block the place of one with a file or a link.
home_args=()
mounted_homes=()
for i in ${home_binds[@]+"${!home_binds[@]}"}; do
  name="${home_names[$i]}"
  if mkdir -p "$wh_dir/home/$name" 2>/dev/null; then
    home_args+=(--bind "${home_binds[$i]}:$container_home/$name")
    mounted_homes+=("$name")
  else
    log "WARNING: ~/$name is not mounted, because $wh_dir/home/$name is not a directory"
  fi
done

# Env file instead of --env: values (GPU lists) may contain commas, which
# --env would split.
# env_line NAME VALUE: the runtimes keep a backslash outside of quotes, and expand `$`
# and backticks inside the container even after a backslash. In quotes, all of Apptainer
# 1.4.5, SingularityCE 4.6.0 and Singularity 3.8.1 misread a backslash at the end, before
# a quote and before another backslash.
env_lines=""
env_line() {
  local value="$2" backslash='\'
  case "$value" in
    *[\$\`$'\n\r']* | *'\\'* | *'\"'* | *'\')
      die "$1 cannot contain \$, a backtick, a line break, or a backslash at the end, before a quote or before another backslash: $value" ;;
  esac
  value=${value//"$backslash"/"$backslash$backslash"}
  value=${value//'"'/"$backslash"'"'}
  env_lines+="$1=\"$value\""$'\n'
}

display_name="${cfg[DISPLAY_NAME]:-}"
if [[ "$display_name" == *[\$\`\\]* ]]; then
  display_name="${display_name//[\$\`\\]/_}"
  log "WARNING: display_name in worker.json contains \$, a backtick or a backslash; reporting it as $display_name"
fi

env_file="$wh_dir.env"
start_id=""
if (( updates )); then read -r start_id </proc/sys/kernel/random/uuid; fi
env_line WH_DIR "$container_wh_dir"
env_line WH_WORKER_NAME "${cfg[WORKER_NAME]}"
[ -z "${cfg[WORKER_ID]:-}" ] || env_line WH_WORKER_ID "${cfg[WORKER_ID]}"
[ -z "$display_name" ] || env_line WH_DISPLAY_NAME "$display_name"
env_line WH_REGISTRATION_URL "${cfg[REGISTRATION_URL]}"
env_line WH_LOGIN_SERVER "${cfg[LOGIN_SERVER]}"
env_line TS_AUTHKEY_FILE /etc/wh/authkey
for name in SSH_USER USER LOGNAME; do env_line "$name" "$container_user"; done
# Reported by the daemon (CONTRACTS §5); the entrypoint links ~/.cache.
env_line WH_LOCAL_VOLUMES "$(join_names ${local_names[@]+"${local_names[@]}"})"
env_line WH_HOME_MOUNTS "$(join_names ${mounted_homes[@]+"${mounted_homes[@]}"})"
env_line WH_CACHE_TARGET "${cfg[CACHE]:-}"
env_line WH_OVERLAY_KIND "$overlay_kind"
env_line WH_OVERLAY_SIZE_MB "$overlay_size_mb"
if [ "${cfg[POOL]:-0}" = 1 ]; then
  env_line WH_POOL_HOST_FILE "$container_wh_dir/pool-host.json"
fi
if (( updates )); then
  env_line WH_UPDATE_DIR /etc/wh/update
  env_line WH_START_ID "$start_id"
fi
if [ -n "$lease_settings" ]; then
  env_line WH_LEASE_ID "${cfg[LEASE_ID]}"
  env_line WH_LEASE_TOKEN_FILE /etc/wh/lease.token
  env_line WH_LEASE_GPU_COUNT "${cfg[GPU_COUNT]}"
  env_line WH_VISIBLE_GPUS "${cfg[VISIBLE_GPUS]}"
  env_line CUDA_VISIBLE_DEVICES "${cfg[VISIBLE_GPUS]}"
  # Slurm and the installer number devices in PCI bus order (NVML order).
  env_line CUDA_DEVICE_ORDER PCI_BUS_ID
fi
printf '%s' "$env_lines" >"$env_file"

# Every worker is contained: it sees its own home (<state>/home), its own
# /tmp and /var/tmp (<state>/work), the storages and local disks, and nothing
# else of the host: no host home (never ~/.ssh or ~/.config), no working
# directory, no hostfs. --contain also leaves out site-wide `bind path` entries,
# except for system files such as /etc/hosts. Do not add `bind-paths` to --no-mount:
# SingularityCE >= 4.4 then leaves out /etc/resolv.conf too. Personal workers may
# add chosen folders of the host home at <container home>/<name>.
mkdir -p "$wh_dir/work"
args=(--cleanenv --env-file "$env_file"
  --contain --no-mount=cwd,hostfs
  --home "$wh_dir/home:$container_home" --workdir "$wh_dir/work"
  --bind "$wh_dir:$container_wh_dir"
  --bind "${cfg[AUTHKEY_FILE]}:/etc/wh/authkey:ro")
if [ -r /etc/machine-id ]; then
  args+=(--bind /etc/machine-id:/etc/wh-host-machine-id:ro)
fi
if (( updates )); then
  # Under --fakeroot a job can make this mount writable, see worker-update.sh.
  args+=(--bind "$releases/status:/etc/wh/update:ro")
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
# Pool jobs run in bubblewrap (wh_runner.py), whose --dev needs it; --contain leaves it out.
[ "${cfg[POOL]:-0}" = 1 ] && args+=(--bind /dev/full)
for bind in ${binds[@]+"${binds[@]}"}; do
  args+=(--bind "$bind")
done
args+=(${home_args[@]+"${home_args[@]}"})

on_signal() {
  trap - TERM INT HUP
  log "stopping instance $instance"
  [ -z "$fetch_pid" ] || kill "$fetch_pid" 2>/dev/null || true
  stop_instance
  stop_watcher
  exit 143
}
fetch_pid=""
trap on_signal TERM INT HUP

log "starting instance $instance ($runtime, WH_DIR=$wh_dir)"
"$runtime" instance start "${args[@]}" "$image" "$instance" || die "cannot start instance $instance"
read_uptime
started_at=$uptime
inst_pid="$("$runtime" instance list "$instance" 2>/dev/null | awk -v name="$instance" '$1 == name && $2 ~ /^[0-9]+$/ { print $2; exit }')"

# ── End of the entrypoint ──
# The instance outlives its startscript: PID 1 in it (appinit) stays until
# `instance stop`. So the launcher watches the startscript, which becomes the
# entrypoint. Other children of PID 1 say nothing: orphans, such as the rest of a job
# or a tailscaled whose entrypoint has ended already, end up there too.

# Prints the parent and the start time of a running process.
process_identity() {
  local stat fields
  { read -r stat <"/proc/$1/stat"; } 2>/dev/null || return 1
  # The name before the last ")" may contain spaces.
  read -ra fields <<<"${stat##*) }"
  [ "${fields[0]}" != Z ] && echo "${fields[1]} ${fields[19]}"
}

entrypoint_pid=0
entrypoint=""  # its identity, or empty if it cannot be watched
if [ -n "$inst_pid" ] && command -v pgrep >/dev/null 2>&1 && process_identity "$inst_pid" >/dev/null; then
  for _ in {1..10}; do
    entrypoint_pid="$(pgrep -o -P "$inst_pid" -f 'wh-entrypoint|/\.singularity\.d/(startscript|actions/)|appinit' || echo 0)"
    entrypoint="$(process_identity "$entrypoint_pid" || true)"
    [ -z "$entrypoint" ] || break
    sleep 0.5
  done
  # Not found on this host: it has ended, or the host hides it (hidepid). The container
  # itself sees it. The pattern does not match its own command line.
  if [ -z "$entrypoint" ] && ! timeout --kill-after=5 20 "$runtime" exec --cleanenv "instance://$instance" \
    pgrep -f '[w]h-entrypoint' >/dev/null 2>&1; then
    entrypoint=ended
  fi
fi
if [ -z "$entrypoint" ]; then
  log "WARNING: cannot see the processes of instance $instance, so it is not restarted when its daemon ends"
fi

entrypoint_ended() {
  [ -n "$entrypoint" ] && [ "$(process_identity "$entrypoint_pid")" != "$entrypoint" ]
}

stop_requested() { [ -f "$wh_dir/stop-requested" ] && [ ! -L "$wh_dir/stop-requested" ]; }

# True if no job and no session is left in the container. Otherwise `work` says what is
# left. The daemon in the container checks it, because a lease has no copy on the host.
nothing_left() {
  # shellcheck disable=SC2016
  if ! work="$(timeout --kill-after=5 20 "$runtime" exec --cleanenv "instance://$instance" sh -c \
    'f=/usr/local/lib/wh/wh_worker_daemon.py; grep -q -e --activity "$f" && exec python3 - --activity <"$f"' 2>/dev/null \
    | head -c 4000 | LC_ALL=C tr -cd '\n -~')"; then
    work=""
  fi
  work="${work:-unknown, because the check in the container failed}"
  [ "$work" = "jobs=0 sessions=0" ]
}

# The daemon or tailscaled has ended, but jobs go on. Only a restart brings the worker
# back, and it would end them, so it has to wait for them.
next_work_check=0
logged_work=""
restart_when_idle() {
  read_uptime
  (( uptime >= next_work_check )) || return 0
  next_work_check=$((uptime + ${WH_WORK_CHECK_SECONDS:-30}))
  if nothing_left; then
    stop_instance
    die "the entrypoint of instance $instance has ended"
  fi
  if [ "${work%%$'\n'*}" != "$logged_work" ]; then
    logged_work="${work%%$'\n'*}"
    log "WARNING: the entrypoint of instance $instance has ended. The worker is restarted when nothing runs in it any more; now: $work"
  fi
}

if [ "${cfg[POOL]:-0}" = 1 ]; then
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

# Sets `marker` and `marker_age` (seconds) from a small file that the container wrote,
# or clears them. Jobs can replace the file at any moment, for example by a link to a
# host file or by a pipe that blocks.
read_marker() {
  local output
  output="$(python3 - "$wh_dir/$1" <<'PY'
import os
import stat
import sys
import time

try:
    fd = os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    info = os.fstat(fd)
    content = os.read(fd, 200).decode("ascii") if stat.S_ISREG(info.st_mode) else ""
    if content.replace("\n", "").isprintable():
        print(int(time.time() - info.st_mtime), content)
except (OSError, ValueError):
    pass
PY
)"
  marker_age="${output%% *}"
  marker="${output#* }"
}

is_reported() {
  [ -e "$wh_dir/reported" ] || return 1
  read_marker reported
  [ "$marker" = "$start_id" ]
}

check_trial() {
  read_uptime
  if is_reported; then
    accept_trial
  elif (( uptime - started_at >= health_seconds )); then
    die "the daemon of the new image completed no report within $health_seconds s"
  fi
}

# From the request to the restart. The server gives up after 30 minutes and starts
# jobs again; the health check and a rollback must be over by then.
update_limit_seconds="${WH_UPDATE_LIMIT_SECONDS:-1440}"
# The server gives a request up one minute after it was last sent, and starts jobs
# again. An older marker comes from before a suspend or a stall of this host. The
# daemon writes the marker again for every repetition, at most 15 s after the sending.
marker_max_seconds=45
update_id=""
update_force=""
update_started=0

limit_reached() {
  read_uptime
  (( uptime - update_started >= update_limit_seconds ))
}

# The running instance is not touched. The same update is never tried again.
fail_update() {
  log "update $update_id failed: $1"
  # First, because the disk may be full.
  rm -rf "${releases:?}/$update_id"
  record_result "$update_id" failed "$1; the worker was not restarted" || true
  update_id=""
}

accept_request() {
  local result_id _
  read_marker update-requested
  if ! discard update-requested; then
    log "WARNING: cannot remove $wh_dir/update-requested; ignoring update requests until the next start"
    updates=0
    return
  fi
  if ! [[ "$marker" =~ ^([0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12})($'\n'(force))?$ ]]; then
    log "ignoring an invalid $wh_dir/update-requested"
    return
  fi
  read -r result_id _ <<<"$(last_result)"
  [ "${BASH_REMATCH[1]}" != "$result_id" ] || return 0
  update_id="${BASH_REMATCH[1]}"
  update_force="${BASH_REMATCH[4]}"
  read_uptime
  update_started=$uptime
  if (( ${marker_age#-} >= marker_max_seconds )); then
    fail_update "the request was not from the last $marker_max_seconds s"
    return
  fi
  log "update $update_id: downloading ${cfg[IMAGE_REF]:-$default_image_ref}"
  if ! record_result "$update_id" installing "downloading the new image"; then
    log "WARNING: cannot record the update; ignoring it"
    update_id=""
    return
  fi
  timeout --kill-after=10 "$update_limit_seconds" bash "$update_lib" --fetch "$runtime" "$releases/$update_id" \
    "${cfg[IMAGE_REF]:-$default_image_ref}" "$image" >"$releases/fetch.log" 2>&1 &
  fetch_pid=$!
}

continue_update() {
  local code=0 obstacle=""
  if [ -n "$fetch_pid" ]; then
    if kill -0 "$fetch_pid" 2>/dev/null; then return; fi
    wait "$fetch_pid" || code=$?
    fetch_pid=""
    if (( code == 124 || code == 137 )); then
      fail_update "the download took longer than $((update_limit_seconds / 60)) minutes"
    elif (( code )); then
      fail_update "$(tail -n 1 "$releases/fetch.log")"
    elif [ -f "$releases/$update_id/unchanged" ]; then
      log "update $update_id: this image already runs"
      record_result "$update_id" succeeded "the newest image already runs" || true
      rm -rf "${releases:?}/$update_id"
      update_id=""
    fi
    [ -n "$update_id" ] || return 0
  fi
  if [ -z "$update_force" ] && ! worker_idle "$releases/$update_id/wh_worker_daemon.py"; then
    if limit_reached; then
      fail_update "the worker was in use for $((update_limit_seconds / 60)) minutes: ${work%%$'\n'*}"
    fi
    return 0
  fi
  if ! write_trial pending "$update_id"; then
    fail_update "cannot write $releases/trial"
    return
  fi
  # A session can start until the last moment, so look once more. Nothing slow
  # may come between this and the stop.
  if [ -z "$update_force" ] && ! worker_idle "$releases/$update_id/wh_worker_daemon.py"; then
    rm -f "$releases/trial"
    return 0
  fi
  if limit_reached; then
    obstacle="the restart was not possible within $((update_limit_seconds / 60)) minutes"
  elif is_replaced "$wh_dir/home"; then
    # Neither the new nor the previous version would start.
    obstacle="$wh_dir/home is a link or a file"
  fi
  if [ -n "$obstacle" ]; then
    rm -f "$releases/trial"
    fail_update "$obstacle"
    return
  fi
  log "update $update_id: restarting instance $instance with the new image"
  stop_instance
  stop_watcher
  start_installed
}

while instance_running; do
  ended=0
  if entrypoint_ended; then
    ended=1
    if stop_requested; then
      stop_instance
      break
    fi
  fi
  if [ -n "$trial" ]; then
    (( ! ended )) || die "the entrypoint of the new image has ended"
    check_trial
  elif [ -n "$update_id" ]; then
    continue_update
  elif (( ended )); then
    restart_when_idle
  elif (( updates )) && { [ -e "$wh_dir/update-requested" ] || [ -L "$wh_dir/update-requested" ]; }; then
    accept_request
  fi
  sleep "$supervise_interval" &
  wait $! || true
done
[ -z "$fetch_pid" ] || kill "$fetch_pid" 2>/dev/null || true
stop_watcher
if [ -n "$trial" ] && is_reported; then
  accept_trial
fi
if stop_requested; then
  log "instance $instance stopped at the orchestrator's request"
  exit 0
fi
die "instance $instance exited"

