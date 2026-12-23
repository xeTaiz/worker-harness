#!/usr/bin/env bash
# Runs one SSH session of a tailcat listener (see wh_listener.py) and records it.
# Usage: wh-session <records_dir> <user> <hide_gpus 0|1>
# tailcat passes the requested command in SSH_ORIGINAL_COMMAND and the client in
# TAILCAT_PEER_KEY. stdout belongs to the session (rsync and scp use it), so
# this script never writes to it.
records_dir="$1" user="$2" hide_gpus="$3"
command="${SSH_ORIGINAL_COMMAND-}"

# fd 3 is the client's stderr. The script's own errors, such as a failed record
# write, are dropped: they must neither reach the client nor end the session.
exec 3>&2 2>/dev/null

# These configure the listener and would otherwise leak into the session.
unset XDG_CONFIG_HOME TAILCAT_ADDR_FILE
. "${records_dir%/*}/worker-env.sh"
. "${records_dir%/*}/session-env.sh"
if [ "$hide_gpus" = 1 ]; then
  export CUDA_VISIBLE_DEVICES=""
fi
cd "$HOME" || cd /

scp_transfer='^scp( -[^ ]+)* -[tf]( |$)'
if [ -z "$command" ]; then
  if [ -t 0 ]; then kind=shell; else kind=script; fi
elif [[ "$command" == "rsync --server"* || "$command" =~ $scp_transfer ]]; then
  kind=transfer
else
  kind=command
fi

(umask 077; mkdir -p "$records_dir")
TZ=UTC printf -v record '%(%Y%m%dT%H%M%SZ)T' -1
record="$records_dir/$record-$$"
TZ=UTC printf -v start '%(%Y-%m-%dT%H:%M:%SZ)T' -1

# write_record <end> <exit code>, both as JSON
write_record() (
  umask 077
  jq -n --arg user "$user" --arg client_key "${TAILCAT_PEER_KEY-}" --arg kind "$kind" \
    --arg command "$command" --arg start "$start" --argjson end "$1" --argjson exit_code "$2" \
    '$ARGS.named' </dev/null >"$record.json.tmp" && mv -f "$record.json.tmp" "$record.json"
)

# Copies stdin to stdout and its first 64 KiB to a file. Beyond the file size
# limit tee gets EFBIG for the file and goes on with stdout.
# A client that disconnects does not end its command: tailcat 0.8.0 stops
# reading the output but keeps the pipes open, so the command goes on, or blocks
# once they are full. Only when tailcat exits does SIGPIPE end tee, and then the
# command at its next output. It is the same without this wrapper.
capture() {
  umask 077
  trap '' XFSZ
  ulimit -f 64
  exec tee "$record.$1"
}

# Written before the command too, so that running and killed sessions are visible.
write_record null null

# Outlive Ctrl-C and Ctrl-\ to complete the record; the command still gets them.
# Never trap HUP: the kernel sends it only to this session leader when the
# terminal hangs up, and to the foreground program when the leader exits.
trap : INT QUIT

case "$kind" in
  shell) bash -l 2>&3 3>&- ;;
  script) bash -s 2>&3 3>&- ;;
  transfer) bash -c "$command" 2>&3 3>&- ;;
  command)
    if [ -t 1 ]; then
      # `ssh -t`: programs need the terminal itself, so the output is not kept.
      bash -c "$command" 2>&3 3>&-
    else
      # No wait for the tee processes: the client's streams, and with them the
      # SSH session, stay open until both are done.
      exec 4> >(exec 3>&-; capture out)
      exec 5> >(exec >&3 3>&- 4>&-; capture err)
      bash -c "$command" >&4 2>&5 3>&- 4>&- 5>&-
    fi
    ;;
esac
code=$?

TZ=UTC printf -v end '"%(%Y-%m-%dT%H:%M:%SZ)T"' -1
write_record "$end" "$code"
exit "$code"
