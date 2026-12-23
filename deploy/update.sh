#!/bin/bash
# Update the production orchestrator to a commit, or go back to the version before.
#
#   deploy/update.sh <commit> [--project DIR]
#   deploy/update.sh --rollback --yes [--project DIR]
#
# DIR holds the operator's compose file (default /docker/worker-harness-mu) and
# the git checkout "worker-harness-forreal" that its service wh-orch is built from.
# Also runs from stdin, before the commit is checked out:
#
#   git fetch origin && git show <commit>:deploy/update.sh | bash -s -- <commit>
#
# The new image is built while the old version serves. Then the service stops,
# the database is saved, and the new version starts. If it does not become
# healthy, the old commit, image and database are restored and started again.
#
# Everything is kept in DIR/update-backups (mode 700):
#   wh-<time>-<commit>.sqlite   database backups, <commit> is the version that wrote it
#   update-<time>-<commit>.log  docker output, and the server log of a failed start
#   pending                     record of a run that has not finished
#   rollback                    record of the last successful update, for --rollback
#
# Exit codes: 0 done, 1 nothing changed or the old version was restored,
# 2 the service needs attention.
set -euo pipefail

SERVICE=wh-orch
CHECKOUT_NAME=worker-harness-forreal
DB_DIR=/var/lib/wh
DB="$DB_DIR/wh.sqlite"
HEALTH_TIMEOUT="${WH_UPDATE_HEALTH_TIMEOUT:-180}"
BUILD_SPACE_KB=$((3 * 1024 * 1024))
SPARE_KB=$((100 * 1024))

project=/docker/worker-harness-mu
target=""
rollback=false
confirmed=false

# What on_exit has to undo: "" nothing, build (checkout and image tag),
# service (the service was stopped as well).
stage=""

# The record of one update, also saved in the files "pending" and "rollback".
old_commit=""
new_commit=""
image=""          # image name the service runs
rollback_image="" # tag that keeps the old image
db_mount=""       # volume or host directory at $DB_DIR
backup=""         # file name of the database backup, empty until it exists

# Runs in a throwaway container of the orchestrator image, because the host
# may have neither Python nor access to the volume.
DB_TOOL=$(cat <<'PY'
import os, shutil, sqlite3, sys

command, db = sys.argv[1:3]


def settle(path):
    """Check a database file and leave it complete without a -wal file."""
    connection = sqlite3.connect(path)
    result = connection.execute("PRAGMA integrity_check").fetchone()[0]
    connection.execute("PRAGMA journal_mode = DELETE")
    connection.close()
    if result != "ok":
        sys.exit(f"integrity check failed: {result}")
    with open(path, "rb") as file:
        os.fsync(file.fileno())


def remove(*paths):
    for path in paths:
        if os.path.exists(path):
            os.unlink(path)


if command != "restore" and not os.path.isfile(db):
    sys.exit(f"{db} does not exist")

if command == "size":  # KiB
    files = [db, db + "-wal"]
    print(sum(os.path.getsize(f) for f in files if os.path.exists(f)) // 1024 + 1)

elif command == "backup":
    final, uid, gid = sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
    partial = final + ".partial"
    os.close(os.open(partial, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    try:
        source = sqlite3.connect(f"file:{db}?mode=rw", uri=True)
        copy = sqlite3.connect(partial)
        source.backup(copy)
        copy.close()
        source.close()
        settle(partial)
        os.chown(partial, uid, gid)
        os.link(partial, final)  # fails if the name is taken
    finally:
        remove(partial)

elif command == "restore":
    staged = db + ".restore"
    try:
        shutil.copyfile(sys.argv[3], staged)
        settle(staged)
        if os.path.exists(db):
            old = os.stat(db)
            os.chown(staged, old.st_uid, old.st_gid)
            os.chmod(staged, old.st_mode & 0o777)
        # SQLite would apply a leftover -wal to the restored file, so it goes first.
        remove(db + "-wal", db + "-shm", db + "-journal")
        os.replace(staged, db)
    finally:
        remove(staged)
    directory = os.open(os.path.dirname(db), os.O_RDONLY)
    os.fsync(directory)
    os.close(directory)
PY
)

say() { printf '%s\n' "$*" || true; }
warn() { printf '%s\n' "$*" >&2 || true; }
die() {
  warn "ERROR: $*"
  exit 1
}

usage() {
  say "usage: update.sh <commit> [--project DIR]"
  say "       update.sh --rollback --yes [--project DIR]"
}

short() { printf '%s' "${1:0:12}"; }

# No background gc: it would keep the lock after this script has ended.
repo() { git -C "$checkout" -c gc.auto=0 -c maintenance.auto=false "$@"; }

free_kb() { df -Pk "$1" | awk 'NR == 2 { print $4 }'; }

container_id() {
  local ids
  ids=$(docker compose ps -aq "$SERVICE") || return 1
  [ -n "$ids" ] && [ "$(wc -l <<<"$ids")" -eq 1 ] || return 1
  printf '%s' "$ids"
}

# db_tool IMAGE COMMAND [ARG...]
db_tool() {
  local tool_image=$1 command=$2
  shift 2
  docker run --rm --network none -v "$db_mount:$DB_DIR" -v "$state_dir:/backup" \
    --entrypoint python3 "$tool_image" -c "$DB_TOOL" "$command" "$DB" "$@"
}

# save_database COMMIT: prints the file name of the new backup.
save_database() {
  local name
  name="wh-$(date -u +%Y%m%dT%H%M%SZ)-$(short "$1").sqlite"
  db_tool "$rollback_image" backup "/backup/$name" "$(id -u)" "$(id -g)" >>"$log" 2>&1 || return 1
  # Docker may see another directory than this shell, for example with a private /tmp.
  [ -s "$state_dir/$name" ] || { warn "The backup did not appear in $state_dir."; return 1; }
  printf '%s' "$name"
}

write_record() {
  printf '%s\n' "old_commit=$old_commit" "new_commit=$new_commit" "image=$image" \
    "rollback_image=$rollback_image" "db_mount=$db_mount" "backup=$backup" \
    >"$state_dir/pending.new" && mv -f "$state_dir/pending.new" "$state_dir/pending"
}

read_record() {
  local key value
  while IFS='=' read -r key value; do
    case "$key" in
      old_commit) old_commit=$value ;;
      new_commit) new_commit=$value ;;
      image) image=$value ;;
      rollback_image) rollback_image=$value ;;
      db_mount) db_mount=$value ;;
      backup) backup=$value ;;
    esac
  done <"$1"
}

start_service() {
  docker compose up -d --no-build --no-deps --force-recreate "$SERVICE" >>"$log" 2>&1
}

# Healthy: running, never restarted, "Tailnet ready" logged, and the image's own
# probe (HTTP API and Tailnet state) passes, three times in a row.
wait_healthy() {
  local deadline=$((SECONDS + HEALTH_TIMEOUT)) passes=0 id state
  while ((SECONDS < deadline)); do
    sleep 2
    id=$(container_id) || continue
    state=$(docker inspect -f '{{.State.Status}} {{.RestartCount}}' "$id") || continue
    case "$state" in
      "running 0" | "created 0") ;;
      *)
        warn "The container does not stay up (state and restarts: $state)."
        return 1
        ;;
    esac
    # Not grep -q: it closes the pipe early, and pipefail reports that as a failure.
    if timeout 15 docker exec "$id" wh-healthcheck ready >/dev/null 2>&1 \
      && docker logs "$id" 2>&1 | grep "Tailnet ready" >/dev/null; then
      passes=$((passes + 1))
      [ "$passes" -lt 3 ] || return 0
    else
      passes=0
    fi
  done
  warn "The service was not healthy within $HEALTH_TIMEOUT s."
  return 1
}

restore_checkout() {
  repo checkout --quiet --detach "$old_commit" || { warn "Cannot check out $(short "$old_commit")."; return 1; }
}

restore_image() {
  docker image tag "$rollback_image" "$image" || { warn "Cannot restore the old image."; return 1; }
}

# The restored version is running, so its record and extra tag can go.
forget_update() {
  rm -f "$state_dir/pending"
  docker image rm "$rollback_image" >>"$log" 2>&1 || true
}

# Stop the service and start the recorded old version with its database.
restore_version() {
  local checkout_ok=true
  docker compose stop "$SERVICE" >>"$log" 2>&1 \
    || { warn "Cannot stop $SERVICE."; return 1; }
  # The old version runs from its image, so a git problem must not keep it down.
  restore_checkout || checkout_ok=false
  restore_image || return 1
  if [ -n "$backup" ]; then
    db_tool "$rollback_image" restore "/backup/$backup" >>"$log" 2>&1 \
      || { warn "Cannot restore the database. $SERVICE stays stopped."; return 1; }
  fi
  start_service || { warn "Cannot start the old version."; return 1; }
  wait_healthy && [ "$checkout_ok" = true ]
}

needs_attention() {
  warn "ATTENTION: $1"
  warn "Details: $log"
  [ -z "$backup" ] || warn "Database backup: $state_dir/$backup"
  warn "After fixing the cause, run this script with --rollback --yes to finish the restore."
  exit 2
}

# on_exit STATUS
# shellcheck disable=SC2329  # called by the EXIT trap
on_exit() {
  trap - EXIT
  # An interrupted restore would leave the service down.
  trap '' HUP INT TERM
  set +e
  case "$stage" in
    "") exit "$1" ;;
    build)
      if ! { restore_checkout && restore_image; }; then
        needs_attention "The old version still runs, but its commit or image name was not restored."
      fi
      forget_update
      warn "Not updated. The old version $(short "$old_commit") was running all the time."
      ;;
    service)
      warn "The update to $(short "$new_commit") failed. Restoring $(short "$old_commit") ..."
      docker compose logs --no-color --tail 1000 "$SERVICE" >>"$log" 2>&1
      restore_version || needs_attention "The old version $(short "$old_commit") was not restored completely."
      forget_update
      warn "Restored: $(short "$old_commit") runs again and is healthy."
      [ -z "$backup" ] || warn "Its database is the backup from the moment it was stopped: $state_dir/$backup"
      warn "Log of the failed update: $log"
      ;;
  esac
  exit 1
}

require_clean_checkout() {
  local changes
  changes=$(repo status --porcelain --untracked-files=no) || die "git status failed in $checkout."
  [ -z "$changes" ] || die "Tracked files in $checkout are modified. Nothing was changed.
$changes"
}

# require_space IMAGE EXTRA_KB
require_space() {
  local db_kb docker_root free need dir
  db_kb=$(db_tool "$1" size) || die "Cannot read the database size."
  docker_root=$(docker info -f '{{.DockerRootDir}}') || die "docker info failed."
  # Room for the backup and for the copy that a restore needs.
  need=$((3 * db_kb + SPARE_KB + $2))
  free=$(free_kb "$docker_root") || die "Cannot read the free space of $docker_root."
  [ "$free" -ge "$need" ] || die "Not enough disk space in $docker_root: $((free / 1024)) MiB free, $((need / 1024)) MiB needed. Old build data can be removed with: docker builder prune"
  need=$((2 * db_kb + SPARE_KB))
  for dir in "$state_dir" "$db_mount"; do
    [[ "$dir" == /* ]] || continue # a named volume is in the Docker root
    free=$(free_kb "$dir") || die "Cannot read the free space of $dir."
    [ "$free" -ge "$need" ] || die "Not enough disk space in $dir: $((free / 1024)) MiB free, $((need / 1024)) MiB needed."
  done
}

update() {
  local id image_id last_image
  [ ! -e "$state_dir/pending" ] \
    || die "The previous run did not finish. Restore the old version first with --rollback --yes."
  require_clean_checkout

  repo fetch --quiet origin || die "git fetch origin failed."
  new_commit=$(repo rev-parse --verify --quiet "$target^{commit}") || die "Unknown commit: $target"
  old_commit=$(repo rev-parse --verify HEAD) || die "Cannot read HEAD of $checkout."
  [ "$new_commit" != "$old_commit" ] \
    || die "$(short "$new_commit") is already checked out. Nothing was changed."
  repo merge-base --is-ancestor "$old_commit" "$new_commit" \
    || die "$(short "$new_commit") is not a descendant of the deployed commit $(short "$old_commit")."

  id=$(container_id) || die "Expected exactly one container of $SERVICE in $project (see docker compose ps -a $SERVICE)."
  image_id=$(docker inspect -f '{{.Image}}' "$id") || die "Cannot inspect the container."
  image=$(docker inspect -f '{{.Config.Image}}' "$id") || die "Cannot inspect the container."
  case "$image" in
    "" | sha256:* | *@*) die "The container of $SERVICE was not started from a named image." ;;
  esac
  db_mount=$(docker inspect -f "{{range .Mounts}}{{if eq .Destination \"$DB_DIR\"}}{{if .Name}}{{.Name}}{{else}}{{.Source}}{{end}}{{end}}{{end}}" "$id") \
    || die "Cannot inspect the container."
  [ -n "$db_mount" ] || die "The container of $SERVICE has no volume at $DB_DIR."
  require_space "$image_id" "$BUILD_SPACE_KB"

  rollback_image="$SERVICE-rollback:$old_commit"
  docker image tag "$image_id" "$rollback_image" || die "Cannot tag the running image."
  write_record || die "Cannot write to $state_dir."
  stage=build

  say "Building $(short "$new_commit"). The old version $(short "$old_commit") keeps serving."
  repo checkout --quiet --detach "$new_commit" || die "git checkout failed."
  docker compose build "$SERVICE" || die "The build failed."

  say "Stopping $SERVICE and saving the database ..."
  stage=service
  docker compose stop "$SERVICE" >>"$log" 2>&1 || die "Cannot stop $SERVICE."
  backup=$(save_database "$old_commit") || die "The database backup failed."
  write_record || die "Cannot write to $state_dir."
  say "Backup: $state_dir/$backup"

  say "Starting $(short "$new_commit") ..."
  start_service || die "The new version did not start."
  wait_healthy || die "The new version is not healthy."

  trap '' HUP INT TERM
  stage=""
  last_image=$(sed -n 's/^rollback_image=//p' "$state_dir/rollback" 2>/dev/null) || true
  mv -f "$state_dir/pending" "$state_dir/rollback" \
    || needs_attention "The new version runs, but its record could not be saved."
  if [ -n "$last_image" ] && [ "$last_image" != "$rollback_image" ]; then
    docker image rm "$last_image" >>"$log" 2>&1 || true
  fi
  say "Done: $(short "$new_commit") runs and is healthy. Undo with --rollback."
}

roll_back() {
  local record="$state_dir/pending" head saved
  [ -e "$record" ] || record="$state_dir/rollback"
  [ -e "$record" ] || die "There is no update to roll back."
  read_record "$record"

  head=$(repo rev-parse --verify HEAD) || die "Cannot read HEAD of $checkout."
  [ "$head" = "$new_commit" ] || { [ "$record" = "$state_dir/pending" ] && [ "$head" = "$old_commit" ]; } \
    || die "The last update deployed $(short "$new_commit"), but $(short "$head") is checked out. Not rolling back."
  require_clean_checkout
  docker image inspect "$rollback_image" >/dev/null 2>&1 || die "The old image $rollback_image no longer exists."

  if [ -n "$backup" ]; then
    [ -f "$state_dir/$backup" ] || die "The backup $state_dir/$backup no longer exists."
    warn "WARNING: This goes back from $(short "$new_commit") to $(short "$old_commit") and to the database $backup."
    warn "All data written after that backup is lost: jobs, users, keys, workers. The current database is saved first if it is readable."
  else
    warn "This finishes an interrupted update: back to $(short "$old_commit"). The database is not changed."
  fi
  [ "$confirmed" = true ] || die "Nothing was changed. Add --yes to do it."
  require_space "$rollback_image" 0

  # From here an update is refused until the rollback has finished.
  trap '' HUP INT TERM
  [ "$record" = "$state_dir/pending" ] || mv -f "$record" "$state_dir/pending" || die "Cannot write to $state_dir."
  say "Rolling back ..."
  docker compose stop "$SERVICE" >>"$log" 2>&1 || needs_attention "Cannot stop $SERVICE."
  if [ -n "$backup" ]; then
    if saved=$(save_database "$head"); then
      say "Current database saved: $state_dir/$saved"
    else
      warn "The current database could not be saved, see $log. Continuing with the rollback."
    fi
  fi
  restore_version || needs_attention "The rollback to $(short "$old_commit") did not finish."
  forget_update
  say "Done: $(short "$old_commit") runs and is healthy."
}

main() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --project)
        [ -n "${2:-}" ] || die "--project needs a directory."
        project=$2
        shift
        ;;
      --rollback) rollback=true ;;
      --yes) confirmed=true ;;
      -h | --help)
        usage
        return
        ;;
      -*) die "Unknown option: $1" ;;
      *)
        [ -z "$target" ] || die "Only one commit can be given."
        target=$1
        ;;
    esac
    shift
  done
  if [ "$rollback" = true ] && [ -n "$target" ]; then
    die "--rollback takes no commit, it goes back to the version before the last update."
  elif [ "$rollback" = false ] && [ -z "$target" ]; then
    usage >&2
    exit 1
  fi

  # The script itself may be on stdin, so no command may read from it. A lost
  # terminal must not kill the script through SIGPIPE.
  exec </dev/null
  trap '' PIPE

  local tool label
  for tool in docker git flock timeout; do
    command -v "$tool" >/dev/null || die "$tool is not installed."
  done
  project=$(cd "$project" 2>/dev/null && pwd) || die "The project directory does not exist. Set it with --project."
  checkout="$project/$CHECKOUT_NAME"
  state_dir="$project/update-backups"
  [ -e "$checkout/.git" ] || die "$checkout is not a git checkout."
  cd "$project"
  [ -d "$state_dir" ] || mkdir -m 700 "$state_dir" || die "Cannot create $state_dir."
  exec 9>"$state_dir/lock"
  flock -n 9 || die "Another update is running."
  # Checked with hidden output, because compose quotes broken env file lines.
  docker compose config --quiet >/dev/null 2>&1 \
    || die "The compose configuration in $project is not valid, or Docker is not reachable. See: docker compose config --quiet"
  label=${target:-rollback}
  log="$state_dir/update-$(date -u +%Y%m%dT%H%M%SZ)-$(short "${label//\//_}").log"

  trap 'on_exit $?' EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  if [ "$rollback" = true ]; then roll_back; else update; fi
}

# One line: bash has read all of it before the checkout replaces this file.
main "$@"; exit
