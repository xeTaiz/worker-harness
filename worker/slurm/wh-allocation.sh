#!/usr/bin/env bash
# One Slurm allocation runs one lease worker.
#
#   wh-allocation.sh <start-wh.sh> <sif> <settings.json>
#
# Signals (submit with `--signal=B:USR1@<warning seconds>`):
#   USR1          checkpoint: relay USR1 to every running job via wh_runner
#   TERM/INT/HUP  stop the worker; bounded by termination_grace_seconds (integer >= 1)
# The walltime from the settings is enforced here too, so shutdown is finite
# even when Slurm's own signal never arrives. Credentials are deleted on exit.
set -euo pipefail
umask 077

log() { echo "[wh-allocation] $*" >&2; }

stop_requested=0
checkpoint_requested=0
trap 'stop_requested=1' TERM INT HUP
trap 'checkpoint_requested=1' USR1

[ $# -eq 3 ] || { echo "usage: wh-allocation.sh <start-wh.sh> <sif> <settings.json>" >&2; exit 2; }
start_wh="$1"
image="$2"
settings="$3"

if ! [[ "${SLURM_RESTART_COUNT:-0}" =~ ^0+$ ]]; then
  log "refusing requeued allocation (lease credentials are single-use)"
  exit 1
fi

mapfile -t config < <(python3 - "$settings" <<'PY' || echo FAILED
import json
import re
import sys

s = json.load(open(sys.argv[1]))
lease_id = s["lease_id"]
if not isinstance(lease_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", lease_id):
    raise ValueError("invalid lease_id")
walltime = s["walltime_seconds"]
grace = s.get("termination_grace_seconds", 30)
# Grace is at least one second: the worker always gets a TERM before KILL.
for value in (walltime, grace):
    if type(value) is not int or value < 1:
        raise ValueError("walltime_seconds and termination_grace_seconds must be integers >= 1")
# The instance is named after the Tailnet hostname, as in start-wh.sh.
instance = s["worker_name"]
if not isinstance(instance, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,62}", instance):
    raise ValueError("invalid worker_name")
runtime = s.get("runtime") or ""
if runtime not in ("", "apptainer", "singularity"):
    raise ValueError("invalid runtime")
for key in ("authkey_file", "lease_token_file"):
    if not isinstance(s[key], str) or "\n" in s[key]:
        raise ValueError(f"invalid {key}")
print(lease_id, walltime, grace, runtime or "-", s["authkey_file"], s["lease_token_file"], instance, sep="\n")
PY
)
if [ "${#config[@]}" -ne 7 ]; then
  log "invalid settings file: $settings"
  exit 1
fi
lease_id="${config[0]}"
walltime="${config[1]}"
grace="${config[2]}"
runtime="${config[3]}"
authkey_file="${config[4]}"
lease_token_file="${config[5]}"
instance="${config[6]}"
if [ "$runtime" = - ]; then
  if command -v apptainer >/dev/null 2>&1; then runtime=apptainer; else runtime=singularity; fi
fi

child=""
cleanup() {
  if [ -n "$child" ] && kill -0 "$child" 2>/dev/null; then
    kill -KILL -- "-$child" 2>/dev/null || true
    "$runtime" instance stop --force "$instance" >/dev/null 2>&1 || true
  fi
  rm -f -- "$authkey_file" "$lease_token_file"
}
trap cleanup EXIT

# Relay a checkpoint to every job that has started and not finished. Jobs
# live in the instance's PID namespace, so the runner is invoked inside it.
checkpoint_jobs() {
  local harness="$(dirname "$settings")/runtime/harness" runner jobdir job
  runner="$(ls -t "$harness"/bin/wh_runner-*.py 2>/dev/null | head -n1 || true)"
  [ -n "$runner" ] || { log "checkpoint: no staged runner"; return 0; }
  for jobdir in "$harness"/jobs/*/; do
    [ -f "$jobdir/runtime.json" ] && [ ! -f "$jobdir/result.json" ] || continue
    job="$(basename "$jobdir")"
    log "checkpoint: signalling job $job"
    "$runtime" exec "instance://$instance" python3 "/var/lib/wh/harness/bin/$(basename "$runner")" \
      signal "/var/lib/wh/harness/jobs/$job" --name checkpoint >/dev/null || log "checkpoint: job $job failed"
  done
}

export WH_STOP_TIMEOUT="$grace"
deadline=$(( $(date +%s) + walltime ))
# New session so the stop can address start-wh.sh and its runtime client as a
# group. start-wh.sh honours WH_STOP_TIMEOUT when stopping the instance.
setsid bash "$start_wh" "$image" --lease "$settings" &
child=$!
log "lease $lease_id started (pid $child, walltime ${walltime}s)"

stop_deadline=0
stop_reason=""
while kill -0 "$child" 2>/dev/null; do
  now=$(date +%s)
  if (( checkpoint_requested )); then
    checkpoint_requested=0
    (( stop_deadline )) || checkpoint_jobs
  fi
  if (( ! stop_deadline )) && { (( stop_requested )) || (( now >= deadline )); }; then
    if (( stop_requested )); then stop_reason=signal; else stop_reason=walltime; fi
    log "stopping worker ($stop_reason)"
    stop_deadline=$(( now + grace + 15 ))
    kill -TERM -- "-$child" 2>/dev/null || kill -TERM "$child" 2>/dev/null || true
  fi
  if (( stop_deadline )) && (( now >= stop_deadline )); then
    log "worker did not stop within grace; killing"
    break
  fi
  sleep 1 &
  wait $! 2>/dev/null || true
done

status=0
if kill -0 "$child" 2>/dev/null; then
  status=137
else
  wait "$child" || status=$?
fi
# Walltime is the lease's normal end; an external stop signal is not.
case "$stop_reason" in
  signal) status=143 ;;
  walltime) (( status == 137 )) || status=0 ;;
esac
log "lease $lease_id finished (status $status)"
exit "$status"
