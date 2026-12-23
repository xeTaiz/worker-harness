#!/usr/bin/env bash
# Update the worker image on this host without losing anybody's work.
#
#   curl -fsSL <public url>/worker-update.sh | bash
#   worker-update.sh [--force]   download the newest image, wait until no job and no
#                                session runs in the worker (--force: do not wait),
#                                then restart the worker with it
#   worker-update.sh --status    show the progress and what the update waits for
#
# Run it once as the user who installed the worker. It keeps the worker's id, config,
# state and storages. Workers with this version are updated from the web UI, by
# start-wh.sh, which uses the first half of this file.
#
# The server does not hold back jobs for this script. A job or session that starts in
# the moment between the last check and the stop of the container is ended.
#
# Every worker (instance) of this host has its own files in
# ~/.local/share/wh-worker/images/releases/<instance>/:
#   <id>/        one release: the image and the host files that belong to it
#   current      symlink to the accepted release
#   trial        `pending <id>`, `selected <id>` or `running <id>`: a release that is
#                not accepted yet
#   result.json  the last update
#   status/      a copy of result.json for the container. It is mounted there, and a job
#                can make that mount writable. So the host only renames finished files
#                into it and never reads it.
# The unit starts the installed ~/.local/share/wh-worker/start-wh.sh, which continues
# with the launcher and image of `current`, or once with those of a pending trial. A kill
# or reboot at any moment leads back to `current`. Workers never share a release. Equal
# images are hard links.
#
# An installed launcher from before this version knows no releases. This script therefore
# puts the new launcher on trial with a drop-in for the unit in $XDG_RUNTIME_DIR, which a
# reboot removes. The installed files change only after a worker accepted the new release.
# The user unit wh-worker-update.service runs the update and continues it after a reboot.

if [ -z "${BASH_SOURCE[0]:-}" ]; then
  # Piped into bash: save the rest of this script, the background run needs a file.
  # The last lines call `main`, so an incomplete download does nothing.
  piped_script="$(mktemp)" || exit 1
  { echo '#!/usr/bin/env bash'; cat; } >"$piped_script"
  WH_PIPED_SCRIPT="$piped_script" exec bash "$piped_script" "$@" </dev/null
fi

default_image_ref=oras://docker.io/xetaiz/wh-worker:forreal-sif
health_seconds="${WH_UPDATE_HEALTH_SECONDS:-180}"
# start-wh.sh is last: once it is installed, the files it needs are there.
host_files=(worker-update.sh wh-pool-watch.py start-wh.sh)

# ── Shared with start-wh.sh ──────────────────────────────────────────
# Callers set share_dir, instance, releases ("$share_dir/images/releases/$instance")
# and runtime. Functions return non-zero on errors, also where `set -e` is off.

# record_result ID installing|succeeded|failed MESSAGE
record_result() {
  mkdir -p "$releases" && python3 - "$releases" "$@" <<'PY'
import json
import os
import sys
import time

releases, update_id, status, message = sys.argv[1:]
message = "".join(c if c.isprintable() else " " for c in message)[:500]


def write(name):
    with open(os.path.join(releases, name), "w") as stream:
        json.dump({"id": update_id, "status": status, "message": message}, stream)
        stream.flush()
        os.fsync(stream.fileno())
    return os.path.join(releases, name)


# Both files are complete before one is renamed, so a full disk changes neither.
result = write(".result.new")
directory = os.path.join(releases, "status")
os.makedirs(directory, exist_ok=True)
mounted = os.open(directory, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW)
os.chmod(f"/proc/self/fd/{mounted}", 0o700)  # a job can have taken the permissions away
copy = write(".status.new")
for _ in range(10):
    try:
        os.replace(copy, "result.json", dst_dir_fd=mounted)  # replaces a link, does not follow it
        break
    except (IsADirectoryError, PermissionError):  # a directory that a job made
        os.rename("result.json", f".{time.time_ns()}", src_dir_fd=mounted, dst_dir_fd=mounted)
else:
    sys.exit("cannot replace the result for the container")
os.replace(result, os.path.join(releases, "result.json"))
PY
}

# Prints `<id> <status> <message>` of the last update, or nothing.
last_result() {
  [ -f "$releases/result.json" ] || return 0
  python3 -c 'import json, sys; r = json.load(open(sys.argv[1])); print(r["id"], r["status"], r["message"])' \
    "$releases/result.json"
}

# A new directory for the next container. Jobs can leave files in the old one that this
# user cannot delete, but it can always be renamed.
renew_status() {
  if [ -e "$releases/status" ] || [ -L "$releases/status" ]; then
    mv -T "$releases/status" "$releases/.old-status.$$.$RANDOM" || return 1
    rm -rf "$releases"/.old-status.* 2>/dev/null || true
  fi
  mkdir "$releases/status" || return 1
  [ ! -f "$releases/result.json" ] || cp "$releases/result.json" "$releases/status/result.json"
}

write_trial() {
  echo "$1 $2" >"$releases/trial.new" && sync "$releases/trial.new" && mv -f "$releases/trial.new" "$releases/trial"
}

set_current() {
  ln -sfn "$1" "$releases/current.new" && mv -fT "$releases/current.new" "$releases/current"
}

is_release() { [ -n "$1" ] && [ -f "$releases/$1/complete" ]; }

# The id of the update that worker-update.sh works on, or nothing.
script_update_id() { cat "$share_dir/images/releases/update.id" 2>/dev/null || true; }

link_image() { ln -f "$1" "$2" 2>/dev/null || cp --reflink=auto "$1" "$2"; }

# The files of a release must be on the disk before a reboot can find it complete.
complete_release() { sync "$1"/* "$1" && touch "$1/complete" && sync "$1/complete" "$1"; }

# copy_release FROM_DIR IMAGE TO_DIR
copy_release() {
  local name
  rm -rf "$3" && mkdir -p "$3" || return 1
  for name in "${host_files[@]}" wh_worker_daemon.py; do
    [ ! -f "$1/$name" ] || cp -p "$1/$name" "$3/$name" || return 1
  done
  link_image "$2" "$3/wh-worker.sif" && complete_release "$3"
}

# Two workers on one host may do this at the same time: the installed files in
# share_dir are read and written only under this lock.
locked() (
  flock 9 || exit 1
  "$@" 9>&-
) 9>"$share_dir/images/releases/lock"

# install_release DIR: make its files the installed ones. Each worker starts its own
# release, whichever files are installed.
install_release() {
  local name
  for name in "${host_files[@]}"; do
    if [ -f "$1/$name" ]; then
      cp "$1/$name" "$share_dir/.$name.new" && chmod 0755 "$share_dir/.$name.new" \
        && sync "$share_dir/.$name.new" && mv -f "$share_dir/.$name.new" "$share_dir/$name" || return 1
    else
      rm -f "$share_dir/$name" || return 1
    fi
  done
  # The other worker may have installed the same file already; mv refuses that.
  [ "$1/wh-worker.sif" -ef "$share_dir/images/wh-worker.sif" ] \
    || { link_image "$1/wh-worker.sif" "$share_dir/images/.wh-worker.sif.new" \
      && mv -f "$share_dir/images/.wh-worker.sif.new" "$share_dir/images/wh-worker.sif"; }
}

# Make the installed files the accepted release of this worker.
adopt_installed() {
  copy_release "$share_dir" "$share_dir/images/wh-worker.sif" "$releases/installed" && set_current installed
}

delete_unused_releases() {
  local path name current script_id
  current="$(readlink "$releases/current")"
  script_id="$(script_update_id)"
  for path in "$releases"/*/; do
    name="$(basename "$path")"
    case "$name" in
      status | current | "$current" | "$script_id") ;;
      *) rm -rf "${releases:?}/$name" ;;
    esac
  done
}

# The other worker on this host may have downloaded the same image already.
share_installed_image() {
  if cmp -s "$1" "$share_dir/images/wh-worker.sif"; then
    link_image "$share_dir/images/wh-worker.sif" "$1.new" && mv -f "$1.new" "$1"
  fi
}

# fetch_release DIR IMAGE_REF [RUNNING_IMAGE]: download a release and check it. The
# last line on stderr is the reason of a failure. DIR/unchanged says that the image
# is the running one.
fetch_release() {
  local dir="$1" ref="$2" running="${3:-}" image="$1/wh-worker.sif" output name size free copies=1
  # /tmp can be small, or count as memory of the unit. A killed download leaves its
  # files only in here, where the next start or attempt deletes them. SingularityCE 4.6.0
  # only respects TMPDIR for this.
  local -x TMPDIR="$dir/tmp" APPTAINER_TMPDIR="$dir/tmp" SINGULARITY_TMPDIR="$dir/tmp"
  rm -rf "$dir" && mkdir -p "$dir/tmp" || return 1
  # Measured with --disable-cache: Apptainer 1.4.5 downloads to a temporary file and copies
  # it, Singularity 3.8.1 and curl write the image directly. The size of the new image is
  # not known: 5 % more than the installed one.
  case "$ref $("$runtime" --version)" in
    http://* | https://* | *" singularity"*" 3."*) ;;
    *) copies=2 ;;
  esac
  size="$(stat -c %s "$share_dir/images/wh-worker.sif")" && free="$(df -Pk "$dir" | awk 'NR == 2 { print $4 }')" || return 1
  size=$((size * copies * 105 / 100)) free=$((free * 1024))
  if (( free < size )); then
    echo "not enough space in $(dirname "$dir"): the download needs about $(numfmt --to=iec "$size"), $(numfmt --to=iec "$free") are free" >&2
    return 1
  fi
  # Without the cache: it would keep one more copy of every image version.
  case "$ref" in
    http://* | https://*) output="$(curl -fsSL -o "$image" "$ref" 2>&1)" ;;
    *://*) output="$("$runtime" pull --disable-cache --force "$image" "$ref" 2>&1)" ;;
    *) output="$("$runtime" pull --disable-cache --force "$image" "docker://$ref" 2>&1)" ;;
  esac || { echo "cannot download $ref: ${output##*$'\n'}" >&2; return 1; }
  # `instance start` runs the %startscript; an image without one never starts the worker.
  output="$("$runtime" inspect --startscript "$image" 2>&1)" || { echo "cannot inspect $ref: ${output##*$'\n'}" >&2; return 1; }
  [[ "$output" == *wh-entrypoint* ]] || { echo "$ref has no startscript that runs wh-entrypoint" >&2; return 1; }
  # From the image itself, never from a container: jobs can change files there.
  "$runtime" exec --cleanenv --contain --no-mount=cwd,hostfs "$image" \
    tar -cf - -C /usr/local/share/wh/host "${host_files[@]}" -C /usr/local/lib/wh wh_worker_daemon.py >"$dir/host.tar" \
    && tar -xf "$dir/host.tar" -C "$dir" --no-same-owner "${host_files[@]}" wh_worker_daemon.py \
    || { echo "$ref does not contain the host files, or it cannot run here" >&2; return 1; }
  rm -rf "$dir/host.tar" "$dir/tmp"
  for name in start-wh.sh worker-update.sh; do
    bash -n "$dir/$name" || { echo "$ref contains a broken $name" >&2; return 1; }
  done
  chmod 0755 "$dir"/*.sh "$dir"/*.py
  if [ -n "$running" ] && cmp -s "$image" "$running"; then touch "$dir/unchanged"; fi
  locked share_installed_image "$image" && complete_release "$dir" || { echo "cannot write $dir" >&2; return 1; }
}

# worker_idle DAEMON_FILE: true if no job and no session runs in the instance.
# Otherwise `work` has the reason in its first line, then one line for each.
worker_idle() {
  local errors="$releases/activity.log"
  # Jobs can replace python3 in the container, so its output is limited.
  if ! work="$(ulimit -f 1024
    set -o pipefail
    timeout --kill-after=5 20 "$runtime" exec --cleanenv "instance://$instance" python3 - --activity \
      <"$1" 2>"$errors" | head -c 4000)"; then
    work="cannot see what runs in the worker: $(tail -n 1 "$errors" | head -c 300)"
  fi
  [ "$work" != "jobs=0 sessions=0" ] || return 0
  # Text from the container must not control the terminal that shows it.
  work="$(LC_ALL=C tr -cd '\n -~' <<<"$work")"
  work="${work:-the check of the worker gave no answer}"
  return 1
}

# ── Command line ─────────────────────────────────────────────────────

update_unit=wh-worker-update.service

say() { echo "$(date '+%F %T') $*" | tee -a "$releases_root/update.log"; }
fail() { echo "worker-update: ERROR: $*" >&2; exit 1; }

# write_file PATH LINE...: a kill leaves the old content or the new one.
write_file() {
  local path="$1"; shift
  printf '%s\n' "$@" >"$path.new" && sync "$path.new" && mv -f "$path.new" "$path"
}

# The state for --status: what happens now.
set_state() { write_file "$releases_root/update.state" "$@"; }

result_text() {
  local status message _
  read -r _ status message <<<"$(last_result)"
  echo "$instance: $status: $message"
}

unit_config_dir() {
  case "$1" in
    wh-worker.service) echo "$HOME/.config/wh-worker" ;;
    *) echo "$HOME/.config/wh-worker-pool" ;;
  esac
}

# use_worker UNIT: sets instance, releases, runtime and image_ref. A worker can be
# installed again at any time, so nothing of this is kept between two checks.
use_worker() {
  local config
  config="$(python3 - "$(unit_config_dir "$1")/worker.json" "$default_image_ref" <<'PY'
import json
import re
import sys

try:
    config = json.load(open(sys.argv[1]))
    name, runtime, image = config["worker_name"], config.get("runtime") or "-", config.get("image") or sys.argv[2]
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,62}", name):
        raise ValueError("invalid worker_name")
except (OSError, ValueError, KeyError, TypeError) as error:
    sys.exit(f"cannot read {sys.argv[1]}: {error}")
print(name, runtime, image, sep="\t")
PY
)" || return 1
  IFS=$'\t' read -r instance runtime image_ref <<<"$config"
  releases="$releases_root/$instance"
  if [ "$runtime" = - ]; then
    # As start-wh.sh finds it: this runs in a user unit too, with the same PATH.
    runtime="$(PATH="$unit_path"; command -v apptainer || command -v singularity)" || runtime=apptainer
  fi
}

# Prints running, stopped or crashed, and how often systemd restarted the unit after a
# crash (0 for systemd before 235). From one query, so that both belong together.
unit_state() {
  local line active="" sub="" status="" result="" restarts=0 state=running
  while IFS= read -r line; do
    case "$line" in
      ActiveState=*) active="${line#*=}" ;;
      SubState=*) sub="${line#*=}" ;;
      ExecMainStatus=*) status="${line#*=}" ;;
      Result=*) result="${line#*=}" ;;
      NRestarts=*) restarts="${line#*=}" ;;
    esac
  done < <(systemctl --user show "$1" -p ActiveState -p SubState -p ExecMainStatus -p Result -p NRestarts)
  case "$active" in
    inactive) state=stopped ;;
    failed)
      # start-wh.sh exits with 143 on SIGTERM, so `systemctl stop` leaves the unit
      # `failed`. After a crash systemd would have started it again.
      if [ "$status" = 143 ] || [ "$result" = timeout ]; then state=stopped; else state=crashed; fi ;;
    *) [ "$sub" != auto-restart ] || state=crashed ;;
  esac
  echo "$state $restarts"
}

instance_exists() {
  "$runtime" instance list "$instance" 2>/dev/null \
    | awk -v name="$instance" '$1 == name { found = 1 } END { exit !found }'
}

# may_restart UNIT: true when the worker can be restarted now, otherwise `work` says why
# not. The check of the container is the last step, because the restart follows it.
may_restart() {
  local state id status _ name="$instance" home
  if ! use_worker "$1" || [ "$instance" != "$name" ]; then
    work="the configuration of $1 changed"
    return 1
  fi
  read -r state _ <<<"$(unit_state "$1")"
  if [ "$state" = stopped ]; then
    work="$1 is stopped; the update continues when it is started"
    return 1
  fi
  home="$share_dir/state/$instance/home"
  if [ -L "$home" ] || { [ -e "$home" ] && [ ! -d "$home" ]; }; then
    work="$home is a link or a file, and the new version does not start with that; put the real directory there"
    return 1
  fi
  [ ! -e "$releases_root/update.force" ] || return 0
  read -r id status _ <<<"$(last_result)"
  # After 30 minutes the server has given up such an update.
  if [ "$status" = installing ] && [ "$id" != "$update_id" ] && [ -n "$(find "$releases/result.json" -mmin -30)" ]; then
    work="update $id, requested in the web UI, is not finished"
    return 1
  fi
  if instance_exists; then
    worker_idle "$releases/$update_id/wh_worker_daemon.py"
    return
  fi
  [ "$state" = running ] || return 0
  work="$1 runs, but $runtime shows no instance $instance, so jobs and sessions cannot be seen"
  return 1
}

# ── The trial of a release ──

drop_in() { echo "${XDG_RUNTIME_DIR:-/run/user/$(id -u)}/systemd/user/$1.d/zz-wh-update.conf"; }

# Prints the arguments that a unit gives to the installed launcher.
launcher_arguments() {
  sed -nE "s#^ExecStart=(%h|$HOME)/\.local/share/wh-worker/start-wh\.sh +##p" "$HOME/.config/systemd/user/$1"
}

write_drop_in() {
  local path arguments
  path="$(drop_in "$1")"
  arguments="$(launcher_arguments "$1")"
  [ -n "$arguments" ] && mkdir -p "$(dirname "$path")" || return 1
  printf '%s\n' "[Service]" "ExecStart=" "ExecStart=$releases/$update_id/start-wh.sh $arguments" >"$path" \
    && systemctl --user daemon-reload
}

# The next start of the unit uses the installed launcher and the accepted release.
undo_trial() {
  local path id=""
  path="$(drop_in "$1")"
  # First: the new launcher takes a start without a trial for a crash of its trial.
  if [ -f "$path" ]; then
    rm -f "$path"
    rmdir "$(dirname "$path")" 2>/dev/null || true
    systemctl --user daemon-reload
  fi
  [ ! -f "$releases/trial" ] || read -r _ id <"$releases/trial" || true
  [ "$id" != "$update_id" ] || rm -f "$releases/trial"
}

# Returns 0 if the release was accepted, 1 if not, 2 if the worker was stopped meanwhile.
wait_for_result() {
  local id status message trial state restarts first_restarts _ reason="gave no result"
  local deadline=$((SECONDS + health_seconds + ${WH_UPDATE_START_SECONDS:-120}))
  read -r _ first_restarts <<<"$(unit_state "$1")"
  while true; do
    # First, because the launcher records a result before it deletes this file.
    trial=1
    [ -f "$releases/trial" ] || trial=""
    read -r id status message <<<"$(last_result)"
    if [ "$id" = "$update_id" ] && [ "$status" != installing ]; then
      undo_trial "$1"
      say "$instance: $status: $message"
      [ "$status" = succeeded ]
      return
    fi
    if [ -z "$trial" ]; then
      undo_trial "$1"
      work="the check of the new image was interrupted; trying again"
      return 2
    fi
    read -r state restarts <<<"$(unit_state "$1")"
    case "$state" in
      stopped)
        undo_trial "$1"
        work="$1 was stopped; the update continues when it is started"
        return 2 ;;
      crashed)
        # A launcher that works names its failure itself, at the latest in the second start.
        if (( restarts > first_restarts )); then reason="failed twice"; break; fi ;;
    esac
    (( SECONDS < deadline )) || break
    sleep "${WH_UPDATE_POLL_SECONDS:-2}"
  done
  say "$instance: failed: the new launcher $reason"
  undo_trial "$1"
  record_result "$update_id" failed "the new launcher $reason; the previous image is started again" || true
  systemctl --user restart "$1" || true
  return 1
}

# update_worker UNIT: one step. Returns 0 when this worker needs nothing more, 1 when the
# update failed and 2 when it must wait; then `work` says for what.
update_worker() {
  local unit="$1" state="" id="" status message current
  use_worker "$unit" || { work="$unit: its worker.json cannot be read"; return 2; }
  if ! is_release "$update_id"; then
    say "$unit was installed again, so it has a new image already"
    undo_trial "$unit"
    return 0
  fi
  [ ! -f "$releases/trial" ] || read -r state id <"$releases/trial" || true
  if [ "$id" = "$update_id" ] && [ "$state" != pending ] && [ -f "$(drop_in "$unit")" ]; then
    wait_for_result "$unit"  # this script was killed after the restart
    return
  fi
  undo_trial "$unit"
  read -r id status message <<<"$(last_result)"
  if [ "$id" = "$update_id" ] && [ "$status" != installing ]; then
    say "$instance: $status: $message"
    [ "$status" = succeeded ]
    return
  fi
  if [ -f "$releases/current/worker-update.sh" ] && cmp -s "$releases/$update_id/wh-worker.sif" "$releases/current/wh-worker.sif"; then
    say "$instance: already up to date"
    return 0
  fi
  current="$(readlink "$releases/current")"
  if [ "$current" != installed ] && [ "$releases/$current/complete" -nt "$releases/$update_id/complete" ]; then
    say "$instance: the web UI installed a newer image meanwhile"
    return 0
  fi
  if [ -f "$releases/$update_id/tried" ] && (( $(wc -l <"$releases/$update_id/tried") >= 3 )); then
    record_result "$update_id" failed "the check of the new image was interrupted 3 times" || true
    say "$instance: failed: the check of the new image was interrupted 3 times"
    return 1
  fi
  may_restart "$unit" || return 2
  if ! record_result "$update_id" installing "the new image starts" || ! write_trial pending "$update_id" \
    || ! write_drop_in "$unit"; then
    undo_trial "$unit"
    say "$instance: failed: cannot prepare the restart of $unit"
    return 1
  fi
  # A job or session can start until the last moment, so look once more. Nothing slow may
  # come between this and the restart.
  if ! may_restart "$unit"; then
    undo_trial "$unit"
    return 2
  fi
  echo x >>"$releases/$update_id/tried"
  systemctl --user restart "$unit" || say "$instance: systemd cannot restart $unit"
  say "$instance: restarted $unit with the new image; checking it for up to $health_seconds s"
  wait_for_result "$unit"
}

# After a failure every worker must run again. If one keeps crashing with the launcher
# that another worker has accepted, the files from before the update return for both.
ensure_workers_run() {
  local unit deadline state crashed _
  for unit in "${units[@]}"; do
    use_worker "$unit" && is_release current || continue
    crashed=0
    deadline=$((SECONDS + ${WH_UPDATE_START_SECONDS:-120}))
    while true; do
      read -r state _ <<<"$(unit_state "$unit")"
      if [ "$state" = stopped ] || instance_exists; then break; fi
      [ "$state" != crashed ] || crashed=1
      if (( SECONDS >= deadline )); then
        # A unit that never crashed runs an instance that this script cannot see.
        if (( crashed )); then
          say "$instance: does not start again; restoring its previous launcher"
          locked install_release "$releases/current" && systemctl --user restart "$unit" || true
        fi
        break
      fi
      sleep "$poll_seconds"
    done
  done
}

finish_update() {
  local unit
  set_state "$@"
  # From here on, a killed run does not start the update again.
  rm -f "$releases_root/update.id" "$releases_root/update.force"
  for unit in "${units[@]}"; do
    use_worker "$unit" || continue
    [ "$(readlink "$releases/current")" = "$update_id" ] || rm -rf "${releases:?}/$update_id"
  done
  systemctl --user disable --quiet "$update_unit"
}

# On SIGTERM: `systemctl stop`, a logout or a shutdown. A unit must not keep a launcher on
# trial that nobody watches: a broken one would be restarted forever.
stop_update() {
  local unit
  trap - TERM
  for unit in "${units[@]}"; do
    if use_worker "$unit" && [ -f "$(drop_in "$unit")" ]; then undo_trial "$unit" || true; fi
  done
  say "stopped; the update continues after a reboot, or when worker-update.sh is run again"
  exit 143
}

run_update() {
  local unit first="" result ref output try code lines remaining waiting update_id work="" shown=""
  update_id="$(script_update_id)"
  if [ -z "$update_id" ]; then
    systemctl --user disable --quiet "$update_unit"
    return
  fi
  trap stop_update TERM
  for unit in "${units[@]}"; do
    use_worker "$unit" || exit 1  # systemd tries it again
    if [ -z "$first" ]; then first="$releases/$update_id" ref="$image_ref"; fi
  done
  use_worker "${units[0]}"
  # Several times: after a reboot this can run before the network is up.
  for try in 1 2 3 4 5; do
    ! is_release "$update_id" || break
    set_state "downloading $ref"
    say "downloading $ref"
    if output="$(fetch_release "$first" "$ref" 2>&1)"; then break; fi
    say "failed: ${output##*$'\n'}"
    if (( try == 5 )); then
      finish_update "failed: ${output##*$'\n'}" "nothing was changed"
      return
    fi
    set_state "the download failed, trying again soon: ${output##*$'\n'}"
    sleep "$retry_seconds"
  done
  for unit in "${units[@]}"; do
    use_worker "$unit"
    is_release "$update_id" || copy_release "$first" "$first/wh-worker.sif" "$releases/$update_id"
    # Before any worker changes the installed files.
    is_release current || locked adopt_installed
  done

  remaining=("${units[@]}")
  while true; do
    waiting=() lines=()
    for unit in "${remaining[@]}"; do
      code=0
      update_worker "$unit" || code=$?
      if (( code == 1 )); then
        result="$(result_text)"
        set_state "$result" "starting the previous image again"
        ensure_workers_run
        finish_update "failed, the previous image runs again: $result"
        return
      elif (( code )); then
        waiting+=("$unit")
        lines+=("$unit: $work")
        if [[ "$work" == jobs=* ]]; then
          lines+=("  look at a pid with: $runtime exec instance://$instance ps -fp <pid>"
            "  end all of them now with: bash $releases_root/worker-update.sh --force")
        fi
      fi
    done
    (( ${#waiting[@]} )) || break
    [ "${lines[0]%%$'\n'*}" = "$shown" ] || say "waiting: ${lines[0]%%$'\n'*}"
    shown="${lines[0]%%$'\n'*}"
    set_state "waiting, last check $(date '+%F %T')" "${lines[@]}"
    remaining=("${waiting[@]}")
    sleep "$poll_seconds"
  done
  finish_update "finished: $(tail -n 1 "$releases_root/update.log")"
}

show_status() {
  local unit
  [ -f "$releases_root/update.state" ] || { echo "no update was started with worker-update.sh"; return; }
  if ! systemctl --user is-active --quiet "$update_unit"; then
    if [ -f "$releases_root/update.id" ]; then
      echo "the update is interrupted; run worker-update.sh again to continue it now. The last state was:"
    else
      echo "no update runs now; the last state was:"
    fi
  fi
  cat "$releases_root/update.state"
  for unit in "${units[@]}"; do
    if use_worker "$unit" && [ -f "$releases/result.json" ]; then echo "last result of $(result_text)"; fi
  done
}

start_update() {
  local tool unit update_id script="$releases_root/worker-update.sh"
  for tool in python3 systemctl flock timeout cmp; do
    command -v "$tool" >/dev/null || fail "$tool is required"
  done
  if [ ! -f "$HOME/.config/wh-worker/worker.json" ] || [ ! -f "$HOME/.config/systemd/user/wh-worker.service" ] \
    || [ ! -f "$share_dir/images/wh-worker.sif" ]; then
    fail "user $(id -un) has no persistent worker on this host (run this as the user who installed the worker)"
  fi
  systemctl --user show-environment >/dev/null 2>&1 || fail "no systemd user instance for $(id -un): log in directly, not with su"
  for unit in "${units[@]}"; do
    use_worker "$unit" || exit 1
    [ -n "$(launcher_arguments "$unit")" ] || fail "$unit does not start $share_dir/start-wh.sh"
  done
  mkdir -p "$releases_root"
  if systemctl --user is-active --quiet "$update_unit"; then
    echo "an update is already running"
    if [ "$1" = --force ]; then
      touch "$releases_root/update.force"
      echo "it will not wait for jobs and sessions any longer"
    fi
  else
    if [ "$1" = --force ]; then touch "$releases_root/update.force"; else rm -f "$releases_root/update.force"; fi
    if ! [ "${BASH_SOURCE[0]}" -ef "$script" ]; then
      cp "${BASH_SOURCE[0]}" "$script.new" && chmod 0755 "$script.new" && mv -f "$script.new" "$script"
    fi
    if [ -z "$(script_update_id)" ]; then
      if ! grep -q worker-update.sh "$share_dir/start-wh.sh"; then
        # Left by an earlier failed update; the old launcher does not use them.
        # What a job made there may stay; the next start renames it.
        for unit in "${units[@]}"; do use_worker "$unit"; rm -rf "${releases:?}" || true; done
      fi
      set_state "starting"
      read -r update_id </proc/sys/kernel/random/uuid
      write_file "$releases_root/update.id" "$update_id"
    fi
    write_file "$HOME/.config/systemd/user/$update_unit" \
      "[Unit]" "Description=Worker Harness worker update" "" \
      "[Service]" "ExecStart=%h/.local/share/wh-worker/images/releases/worker-update.sh --run" \
      "Restart=on-failure" "RestartSec=60" "" \
      "[Install]" "WantedBy=default.target"
    systemctl --user daemon-reload
    systemctl --user enable --quiet "$update_unit"
    systemctl --user restart "$update_unit" || fail "cannot start $update_unit"
    echo "the update runs in the background, you can log out"
    if [ "$(loginctl show-user "$(id -un)" -p Linger --value 2>/dev/null)" = no ]; then
      echo "WARNING: this user has no lingering, so the worker and the update stop at logout (loginctl enable-linger $(id -un))"
    fi
  fi
  echo "  progress: bash $script --status"
  echo "  log:      tail -f $releases_root/update.log"
}

main() {
  set -euo pipefail
  umask 077
  [ -z "${WH_PIPED_SCRIPT:-}" ] || trap 'rm -f "$WH_PIPED_SCRIPT"' EXIT
  unit_path="${PATH:-}"
  # The runtime comes from worker.json or unit_path; everything else is a system tool.
  PATH="${PATH:+$PATH:}/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
  share_dir="$HOME/.local/share/wh-worker"
  releases_root="$share_dir/images/releases"
  poll_seconds="${WH_UPDATE_POLL_SECONDS:-15}"
  retry_seconds="${WH_UPDATE_RETRY_SECONDS:-30}"
  units=(wh-worker.service)
  if [ -f "$HOME/.config/systemd/user/wh-worker-pool.service" ] && [ -f "$HOME/.config/wh-worker-pool/worker.json" ]; then
    units+=(wh-worker-pool.service)
  fi
  case "${1:-}" in
    "" | --force) start_update "${1:-}" ;;
    --status) show_status ;;
    --run) run_update ;;
    --fetch) runtime="$2"; fetch_release "${@:3}" ;;
    *) echo "usage: worker-update.sh [--force | --status]" >&2; exit 2 ;;
  esac
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then main "$@"; fi
