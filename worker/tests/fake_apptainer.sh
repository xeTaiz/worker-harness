#!/usr/bin/env bash
# Fake apptainer/singularity for start-wh.sh tests. Records argv to $FAKE_LOG
# and keeps instance state as files in $FAKE_STATE.
#   FAKE_LIST_BEFORE_EXIT  number of `instance list` calls a started instance survives
#   FAKE_STOP_REQUESTED=1  the "container" leaves WH_DIR/stop-requested when it exits
#   FAKE_START_FAIL=1      `instance start` fails
#   FAKE_NO_STARTSCRIPT=1  `inspect --startscript` prints nothing (image converted from OCI)
#   FAKE_SUID_INSTALL=0|1  `buildcfg` reports this SUID build (unset: buildcfg fails)
#   FAKE_LIBEXEC           LIBEXECDIR reported by `buildcfg`
#   FAKE_CONF              APPTAINER_CONF_FILE reported by `buildcfg`
#   FAKE_PACKAGE           PACKAGE_NAME reported by `buildcfg` (default apptainer)
#   FAKE_NO_SPARSE=1       `overlay create --help` lacks --sparse (Singularity 3.8)
set -euo pipefail
python3 -c 'import json, os, sys; open(os.environ["FAKE_LOG"], "a").write(json.dumps([os.path.basename(sys.argv[1])] + sys.argv[2:]) + "\n")' "$0" "$@"
if [ "${1:-}" = inspect ]; then
  [ "${FAKE_NO_STARTSCRIPT:-0}" = 1 ] || echo 'exec /usr/local/bin/wh-entrypoint "$@"'
  exit 0
fi
if [ "${1:-}" = buildcfg ]; then
  [ -n "${FAKE_SUID_INSTALL:-}" ] || exit 1
  printf 'PACKAGE_NAME=%s\nLIBEXECDIR=%s\nAPPTAINER_CONF_FILE=%s\nAPPTAINER_SUID_INSTALL=%s\n' \
    "${FAKE_PACKAGE:-apptainer}" "${FAKE_LIBEXEC:-/nonexistent}" "${FAKE_CONF:-/nonexistent/apptainer.conf}" "$FAKE_SUID_INSTALL"
  exit 0
fi
if [ "${1:-}" = overlay ] && [ "${2:-}" = create ]; then
  if [ "${3:-}" = --help ]; then
    echo '  -s, --size int             size of the EXT3 writable overlay in MiB'
    [ "${FAKE_NO_SPARSE:-0}" = 1 ] || echo '  -S, --sparse               create a sparse overlay'
    exit 0
  fi
  size=64
  prev=""
  for arg in "${@:3}"; do
    [ "$prev" = --size ] && size="$arg"
    prev="$arg"
  done
  truncate -s "${size}M" "${!#}"
  exit 0
fi
state="${FAKE_STATE:?}"
mkdir -p "$state"
[ "${1:-}" = instance ] || exit 0
action="$2"; shift 2
name="${!#}"
case "$action" in
  start)
    [ "${FAKE_START_FAIL:-0}" = 1 ] && exit 255
    wh_dir=""
    prev=""
    for arg in "$@"; do
      if [ "$prev" = --bind ] && [[ "$arg" == *:/var/lib/wh ]]; then wh_dir="${arg%:/var/lib/wh}"; fi
      prev="$arg"
    done
    printf '%s\n%s\n' "${FAKE_LIST_BEFORE_EXIT:-2}" "$wh_dir" >"$state/$name"
    ;;
  list)
    [ -f "$state/$name" ] || { echo "INSTANCE NAME    PID    IP    IMAGE"; exit 0; }
    { read -r remaining; read -r wh_dir; } <"$state/$name"
    if [ "$remaining" -le 0 ]; then
      rm -f "$state/$name"
      [ "${FAKE_STOP_REQUESTED:-0}" = 1 ] && [ -n "$wh_dir" ] && date >"$wh_dir/stop-requested"
      echo "INSTANCE NAME    PID    IP    IMAGE"
      exit 0
    fi
    printf '%s\n%s\n' "$((remaining - 1))" "$wh_dir" >"$state/$name"
    echo "INSTANCE NAME    PID    IP    IMAGE"
    # No PID, so that the launcher does not look at a real process of this machine.
    echo "$name    -    -    /x.sif"
    ;;
  stop)
    rm -f "$state/$name"
    ;;
esac
