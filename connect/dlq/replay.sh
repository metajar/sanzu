#!/bin/sh
# Entrypoint of the DLQ replay, run inside the Connect image (busybox) with the repo's
# connect/ at /connect (docs/dlq-replay.md; `make dlq-replay ARGS=...`, Helm dlqReplay.*).
# Stdout: one line per record, then a summary. Stderr: Connect's warnings.
set -eu

usage() {
  cat <<'EOF'
usage: replay.sh [options]          (each also as env REPLAY_<NAME>)
  --dry-run            count and sample the whole retained topic; writes and commits nothing
  --class REGEX        only classes matching REGEX, e.g. 'insert:469' or '^decode'
  --from TIME          only records dead-lettered at or after TIME (unix seconds or RFC3339)
  --to TIME            only records dead-lettered at or before TIME
  --group NAME         consumer group holding the replay position [sanzu-dlq-replay]
  --include-batched    also insert rows of a batched input (MAY DUPLICATE stored rows)
  --include-legacy     also insert rows dead-lettered by 0.1.0 (no sanzu_stage header); safe only
                       if that install never ran with input batching (inputBatchCount > 1)
  --samples N          records a dry run shows [5]
  --idle SECONDS       stop after this long with nothing left to do [20]
EOF
}
die() { echo "dlq-replay: $*" >&2; exit 2; }

dry=${REPLAY_DRY_RUN:-false}
class=${REPLAY_CLASS:-}
from=${REPLAY_FROM:-}
to=${REPLAY_TO:-}
group=${REPLAY_GROUP:-sanzu-dlq-replay}
batched=${REPLAY_INCLUDE_BATCHED:-false}
legacy=${REPLAY_INCLUDE_LEGACY:-false}
samples=${REPLAY_SAMPLES:-5}
idle=${REPLAY_IDLE:-20}
while [ $# -gt 0 ]; do
  a=$1; shift
  case "$a" in
    --*=*) v=${a#*=}; a=${a%%=*}; set -- "$v" "$@" ;;
  esac
  case "$a" in
    --dry-run) dry=true ;;
    --include-batched) batched=true ;;
    --include-legacy) legacy=true ;;
    --class | --from | --to | --group | --samples | --idle)
      [ $# -gt 0 ] || die "$a needs a value"
      case "$a" in
        --class) class=$1 ;;
        --from) from=$1 ;;
        --to) to=$1 ;;
        --group) group=$1 ;;
        --samples) samples=$1 ;;
        --idle) idle=$1 ;;
      esac
      shift ;;
    -h | --help) usage; exit 0 ;;
    *) usage >&2; die "unknown option $a" ;;
  esac
done
case "$dry" in true | false) ;; *) die "REPLAY_DRY_RUN must be true or false" ;; esac
case "$batched" in true | false) ;; *) die "REPLAY_INCLUDE_BATCHED must be true or false" ;; esac
case "$legacy" in true | false) ;; *) die "REPLAY_INCLUDE_LEGACY must be true or false" ;; esac
for n in "$samples" "$idle"; do case "$n" in '' | *[!0-9]*) die "--samples and --idle take a number, got '$n'" ;; esac; done
[ -n "$group" ] || die "--group must not be empty"

here=$(cd "$(dirname "$0")" && pwd)
# SANZU_DELIVERY picks the config, as for the pipeline: exactly-once (replay.yaml, through sanzu_clickhouse)
# or at-least-once (replay-at-least-once.yaml, http_client). Both run in the Sanzu build of Connect.
delivery=${SANZU_DELIVERY:-exactly-once}
case "$delivery" in
  exactly-once) cfg=replay.yaml ;;
  at-least-once) cfg=replay-at-least-once.yaml ;;
  *) die "SANZU_DELIVERY must be exactly-once or at-least-once, got '$delivery'" ;;
esac
# The Connect binary of the Sanzu build (its ENTRYPOINT)
connect=${REPLAY_CONNECT_BIN:-/redpanda-connect}

# ms TIME -> unix milliseconds
ms() {
  case "$1" in
    *[!0-9]*)
      _s=$(printf '"%s"\n' "$1" | "$connect" blobl 'root = this.ts_parse("2006-01-02T15:04:05Z07:00").ts_unix()' 2>/dev/null) || _s=
      case "$_s" in '' | *[!0-9]*) die "cannot read time '$1' (unix seconds or RFC3339, e.g. 2026-01-31T12:00:00Z)" ;; esac ;;
    *) _s=$1 ;;
  esac
  echo "${_s}000"
}
REPLAY_FROM_MS=0
REPLAY_TO_MS=9999999999999
if [ -n "$from" ]; then REPLAY_FROM_MS=$(ms "$from"); fi
# --to includes the whole of its second
if [ -n "$to" ]; then _t=$(ms "$to"); REPLAY_TO_MS=$((_t + 999)); fi
# A bad regex would fail every record: refuse it here.
echo '""' | REPLAY_CLASS=$class "$connect" blobl 'root = this.re_match(env("REPLAY_CLASS").or(""))' 2>/dev/null |
  grep -qx -e true -e false || die "--class is not a valid regular expression: $class"

REPLAY_START_MS=$(echo '""' | "$connect" blobl 'root = now().ts_unix_milli()')
REPLAY_RUN=${REPLAY_RUN:-$(date -u +%Y%m%dT%H%M%SZ)-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')}
REPLAY_DRY_RUN=$dry
REPLAY_CLASS=$class
REPLAY_INCLUDE_BATCHED=$batched
REPLAY_INCLUDE_LEGACY=$legacy
REPLAY_CONSUMER_GROUP=$group
REPLAY_TOPICS=${KAFKA_TOPIC_DLQ:-flows-dlq}
if [ "$dry" = true ]; then REPLAY_CONSUMER_GROUP=; REPLAY_TOPICS=$REPLAY_TOPICS:0-255; fi
export REPLAY_FROM_MS REPLAY_TO_MS REPLAY_START_MS REPLAY_RUN REPLAY_DRY_RUN REPLAY_CLASS \
  REPLAY_INCLUDE_BATCHED REPLAY_INCLUDE_LEGACY REPLAY_CONSUMER_GROUP REPLAY_TOPICS

tmp=$(mktemp -d)
pid=
cleanup() {
  [ -z "$pid" ] || kill "$pid" 2>/dev/null || true
  rm -rf "$tmp"
}
trap cleanup EXIT
mkfifo "$tmp/log"
echo "0 0" >"$tmp/state"
awk_pid=

# Exactly-once mode: a replay that did not finish may have stored a row in raw before its rollups got it,
# and nothing counts that (docs/dlq-replay.md). Say what to do, on stderr, with the hours of the insert
# records this run received (UTC, as many as 20; their own time_received, not the hour of the replay).
note_unfinished() {
  { [ "$delivery" = exactly-once ] && [ "$dry" != true ]; } || return 0
  [ -z "$awk_pid" ] || wait "$awk_pid" 2>/dev/null || true
  echo "dlq-replay: this run did not finish. Run it again until it does, then check the rollups for the hours of the replayed rows' time_received (not the hour of the replay) with clickhouse/verify_rollups.sh and rebuild a reported shortfall from raw: docs/dlq-replay.md" >&2
  if [ -s "$tmp/hours" ]; then
    echo "dlq-replay: hours (UTC) of the insert records this run received:" >&2
    sort -u "$tmp/hours" | sed -n '1,20{s/T/ /;s/$/:00/;s/^/  /;p}' >&2
    _more=$(sort -u "$tmp/hours" | sed -n '21,$p' | wc -l)
    [ "$_more" -eq 0 ] || echo "  and $_more more hours" >&2
  fi
}

if [ "$dry" = true ]; then
  echo "dlq-replay: dry run of ${KAFKA_TOPIC_DLQ:-flows-dlq} (run $REPLAY_RUN)"
else
  echo "dlq-replay: replaying ${KAFKA_TOPIC_DLQ:-flows-dlq} as group $group (run $REPLAY_RUN, $delivery)"
  [ "$delivery" != exactly-once ] ||
    echo "dlq-replay: if an earlier run was interrupted, check the rollups after this one (docs/dlq-replay.md)" >&2
fi

# Splits Connect's output: report lines (stdout), progress feed (state file: received,
# done), counts (counts file), anything else (stderr).
awk -v state="$tmp/state" -v counts="$tmp/counts" -v broken="$tmp/broken" -v hours="$tmp/hours" -v dry="$dry" -v samples="$samples" '
  function progress() { printf "%d %d\n", recv, done > state; close(state) }
  function count(action, class) { n[action " " (class == "" ? "-" : class)]++ }
  /^\{"action":/ {
    split($0, f, "\"")
    count(f[4], f[8])
    if (dry != "true") print
    else if (f[4] != "deferred_newer" && f[4] != "skipped_filter" && shown < samples) { shown++; print "sample " $0 }
    fflush()
    # records newer than a dry run must not keep it going
    if (f[4] != "deferred_newer") { done++; progress() }
    next
  }
  /msg="?sanzu_recv/ {
    recv++; progress()
    # the hour of the time_received of an insert record (replay.yaml), for the note of an unfinished run
    if (match($0, /sanzu_recv [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]/)) {
      h = substr($0, RSTART + 11, 13)
      if (!(h in seenh)) { seenh[h] = 1; print h >> hours; close(hours) }
    }
    next
  }
  /msg="sanzu_held / {
    s = substr($0, index($0, "msg=\"sanzu_held ") + 16); sub(/".*/, "", s); split(s, h, " ")
    # a dry run reports these through its report line
    if (dry != "true") {
      count(h[1], h[2])
      printf "{\"action\":\"%s\",\"class\":\"%s\",\"offset\":%s,\"partition\":%s}\n", h[1], h[2], h[4], h[3]
      fflush()
    }
    next
  }
  # transient (retried until the column exists), unlike other 117s: the user must see it
  /Code: 117\. DB::Exception: Unknown field found while parsing/ { print > "/dev/stderr"; fflush("/dev/stderr"); next }
  # a DATA error: the record is reported as redlq and keeps the full text in sanzu_error
  /msg="HTTP request to .*Code: (6|16|26|27|38|41|53|69|70|72|117|131|321|349|441|467|469|675|676)[^0-9]/ { next }
  /Failed to connect to (redpanda|kafka_franz)|AUTHORIZATION_FAILED/ { print > broken }
  # shutdown noise: the fetch in flight is cancelled, held records are nacked
  /context canceled|use of closed network connection|held for the next run/ { next }
  { print > "/dev/stderr" }
  END { for (k in n) print k, n[k] > counts }
' <"$tmp/log" &
awk_pid=$!
"$connect" run "$here/$cfg" >"$tmp/log" 2>&1 &
pid=$!
trap 'echo "dlq-replay: interrupted; run again to resume" >&2; kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null || true; note_unfinished; exit 130' INT TERM

# Connect has no "end of topic": stop it once every record it handed out is done and
# nothing new has arrived for $idle s. A record being retried is not done, so an outage
# never ends the run.
last= quiet=0
while kill -0 "$pid" 2>/dev/null; do
  sleep 1
  read -r recv finished <"$tmp/state" || continue
  now="$recv $finished"
  if [ "$now" = "$last" ] && [ "${finished:-0}" -ge "${recv:-0}" ]; then quiet=$((quiet + 1)); else quiet=0; fi
  last=$now
  [ "$quiet" -lt "$idle" ] || break
done
stopped=0
if kill -0 "$pid" 2>/dev/null; then stopped=1; kill "$pid"; fi
rc=0
wait "$pid" || rc=$?
pid=
wait "$awk_pid" || true
[ "$stopped" = 1 ] || { note_unfinished; die "Connect exited on its own (status $rc); see the messages above"; }

touch "$tmp/counts"
awk -v dry="$dry" '
  { n[$1] += $3; line[NR] = sprintf("  %-18s %-14s %d", $1, $2, $3); total += $3 }
  END {
    printf "summary%s (action, class, records):\n", dry == "true" ? " of a dry run, nothing written" : ""
    for (i = 1; i <= NR; i++) print line[i]
    printf "total=%d replayed=%d redlq=%d skipped_filter=%d skipped_batched=%d skipped_legacy=%d skipped_own_run=%d deferred_newer=%d\n",
      total, n["replayed"], n["redlq"], n["skipped_filter"], n["skipped_batched"], n["skipped_legacy"], n["skipped_own_run"], n["deferred_newer"]
  }
' <"$tmp/counts" >"$tmp/summary"
cat "$tmp/summary"
# "nothing left" and "could not read" look the same from here: do not report success.
if [ -f "$tmp/broken" ]; then
  echo "dlq-replay: Kafka connection or authorization errors (above): the run may be incomplete; fix and run again" >&2
  note_unfinished
  exit 1
fi
