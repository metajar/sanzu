#!/bin/sh
# Set the consumer group of Connect back, so that deleted or lost raw rows are read from Kafka again. Or, with
# --caught-up, check that Connect has read everything of some hours (read-only).
# The procedures: docs/operations-runbook.md, "Deleting raw rows and replaying them" and "A ClickHouse server is lost
# for good". Do not reset by hand with --to-datetime: it also moves a partition that lags FORWARD, over records that
# were never read.
#
# Usage:
#   clickhouse/replay_offsets.sh --docker [--project NAME] --from 'YYYY-MM-DD HH:00' [--apply]
#   clickhouse/replay_offsets.sh --helm --namespace NS --release NAME --from 'YYYY-MM-DD HH:00' [--apply]
#   clickhouse/replay_offsets.sh --docker|--helm ... --caught-up --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'
#
#   --from                the first deleted (or damaged) hour: a whole hour in the ClickHouse server's time zone (UTC as
#                         shipped)
#   --apply               set the offsets. Without it the plan is printed and nothing is changed. Run the plan BEFORE
#                         you delete: if it ends with 4, Kafka can no longer give the rows back
#   --caught-up           read-only, Connect may run: has every partition's committed offset passed the records of the
#                         hours from --from to --to (exclusive)? Says "not yet" rather too often than too rarely. When
#                         they are, it prints from when a rollup of these hours may be rebuilt while Connect runs: in 60
#                         minutes, or the deduplication window of flows_local if a server has a longer one
#   --margin-minutes N    0 to 1440. Plan: look N minutes before the hour (default 10). --caught-up: N minutes after the
#                         range (default 30). See "Time"
#   --accept-deleted      only after exit status 4: go on from the oldest record Kafka still has in the partitions that
#                         the refusal names. Records before it are lost
#   --topic, --group      default flows-raw and sanzu-connect; with --helm what the Connect Deployment uses
#   --dropped-replica HOST   do not ask the ClickHouse server HOST (it is lost) for the time
#   --project, --chi, --secret   as for raise_generation.sh
#   -h, --help
#
# Per partition the new offset (target) is the EARLIER of
#   - the committed offset: never forward, so a partition that lags keeps what it has not read, and
#   - the first record whose Kafka time is at or after --from, less the margin.
# A partition without a committed offset starts at its oldest record, as Connect would. Rows that are still in raw are
# found there by the sink and not stored again: an offset that is too early costs time, not accuracy.
#
# Time: a row's time_received is when the collector got the packet. Kafka's record time is set by the same process a
# little later, when the record goes into a batch (much later if the broker was away). So the records of an hour start at
# or after the first record with that Kafka time; the margin covers a clock that was set back, or a topic with the
# broker's time. The end of an hour is less sharp: a record of it can carry a later Kafka time. Hence the longer margin
# of --caught-up. A producer that was held up for longer than that is not noticed.
#
# Output: tab-separated on stdout, a header, then a line per partition. Messages go to stderr.
#   plan, --apply   partition  committed  log_start  log_end  target  read_again     (- = none)
#   --caught-up     partition  committed  needed  past                               (past: yes or no)
#
# Exit status (1 to 5: nothing was changed):
#   0  the plan is printed; --apply: set, read back and equal; --caught-up: every partition is past
#   1  --caught-up only: not yet
#   2  usage, or a needed tool is missing
#   3  Connect, a DLQ replay or another member of the group is running
#   4  a record that is needed is no longer in Kafka, or Kafka cannot show that it still has all of them. Not for a
#      partition that is merely quiet, as long as --from is younger than the topic's retention (at most 48 h)
#   5  could not check: a partition cannot be read, the group does not exist, no access
#   6  the reset was sent, but the offsets read back are not the ones asked for: do NOT start Connect; run it again
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
mode="" project="" ns="" release="" chi="" secret="" lost="" nothing="Nothing changed."
from="" to="" apply=0 caught=0 margin="" accept=0 topic="" group=""

say() { echo "replay_offsets: $*" >&2; }
die() { _c=$1; shift; echo "replay_offsets: ERROR: $*" >&2; exit "$_c"; }
usage() { sed -n '2,/^set -eu$/{/^set -eu$/d;s/^# \{0,1\}//;p;}' "$0"; }
. "$ROOT/clickhouse/operator_lib.sh"

while [ $# -gt 0 ]; do
    case $1 in
        --docker) mode=${mode:+both}; mode=${mode:-docker} ;;
        --helm) mode=${mode:+both}; mode=${mode:-helm} ;;
        --apply) apply=1 ;;
        --caught-up) caught=1 ;;
        --accept-deleted) accept=1 ;;
        -h|--help) usage; exit 0 ;;
        --project|--namespace|--release|--chi|--secret|--from|--to|--margin-minutes|--topic|--group|--dropped-replica)
            [ $# -ge 2 ] && [ -n "$2" ] || die 2 "$1 needs a value"
            case $1 in
                --project) project=$2 ;;
                --namespace) ns=$2 ;;
                --release) release=$2 ;;
                --chi) chi=$2 ;;
                --secret) secret=$2 ;;
                --from) from=$2 ;;
                --to) to=$2 ;;
                --margin-minutes) margin=$2 ;;
                --topic) topic=$2 ;;
                --group) group=$2 ;;
                --dropped-replica) lost=$2 ;;
            esac
            shift ;;
        *) die 2 "unknown argument '$1' (--help)" ;;
    esac
    shift
done
whole_hour() {
    case $2 in
        [0-9][0-9][0-9][0-9]-[01][0-9]-[0-3][0-9]\ [0-2][0-9]:00) ;;
        *) die 2 "$1 must be a whole hour, 'YYYY-MM-DD HH:00' (got '$2')" ;;
    esac
}
whole_hour --from "$from"
if [ "$caught" = 1 ]; then
    [ "$apply$accept" = 00 ] || die 2 "--caught-up is read-only: not with --apply or --accept-deleted"
    whole_hour --to "$to"
else
    [ -z "$to" ] || die 2 "--to belongs to --caught-up: a replay always goes on to the newest record"
fi
[ -n "$margin" ] || { [ "$caught" = 1 ] && margin=30 || margin=10; }
is_number "$margin" && [ "$margin" -le 1440 ] || die 2 "--margin-minutes must be a number from 0 to 1440"
check_lost_name
check_target
open_clickhouse
[ "$caught" = 1 ] || connect_at_zero
open_kafka

# ------------------------------------------------------------------ the hours, in the server's time zone
# the second and fourth column: is it the same hour when written out again (2026-02-31 is not)
h2=${to:-$from}
span=$(ch "SELECT toUnixTimestamp(toDateTime('$from:00')), formatDateTime(toDateTime('$from:00'), '%Y-%m-%d %H:00') = '$from',
                  toUnixTimestamp(toDateTime('$h2:00')), formatDateTime(toDateTime('$h2:00'), '%Y-%m-%d %H:00') = '$h2',
                  toUnixTimestamp(now()), toUnixTimestamp(toStartOfHour(now())), timezone() FORMAT TSV" | tr '\t' ' ') || span=""
# shellcheck disable=SC2086
set -- $span
[ $# = 7 ] || die 5 "ClickHouse cannot read --from '$from'${to:+ / --to '$to'}. $nothing"
first=$1 end=$3 now=$5 open_hour=$6 tz=$7
[ "$2$4" = 11 ] || die 2 "there is no such hour in $tz: '$from'${to:+ or '$to'}"
[ "$first" -le "$now" ] || die 2 "--from '$from' is in the future ($tz)"
if [ "$caught" = 1 ]; then
    [ "$first" -lt "$end" ] || die 2 "--from must be before --to"
    at=$((end + margin * 60))
else
    at=$((first - margin * 60))
fi

# ------------------------------------------------------------------ Kafka
# probe SCRIPT: runs it, and turns what the tools print into lines
#   state STATE MEMBERS | nogroup | part P COMMITTED START END AT ("-" = none) | error TEXT
# The committed offsets are read before the end of the log: in between it only grows.
COMMITTED='echo "#state"; t kafka-consumer-groups.sh --describe --group '"$group"' --state 2>&1; echo "#rc $?"
echo "#committed"; t kafka-consumer-groups.sh --describe --group '"$group"' --offsets 2>&1; echo "#rc $?"'
OFFSETS='echo "#start"; t kafka-get-offsets.sh --topic '"$topic"' --time -2 2>&1; echo "#rc $?"
echo "#at"; t kafka-get-offsets.sh --topic '"$topic"' --time '"$((at * 1000))"' 2>&1; echo "#rc $?"
echo "#end"; t kafka-get-offsets.sh --topic '"$topic"' --time -1 2>&1; echo "#rc $?"'
probe() {
    raw=$(kafka_sh "$1
echo '#complete'") || die "$bad" "cannot run the Kafka tools in $kafka. $nothing"
    facts=$(printf '%s\n' "$raw" | awk -v topic="$topic" -v group="$group" -v all="$2" '
        function num(x) { return x ~ /^[0-9]+$/ }
        function err(x) { if (!bad++) first = x }
        /^#complete$/ { complete = 1; next }
        /^#rc / { if ($2 != 0 && !none) err("the Kafka tool for \"" sec "\" ended with status " $2 (last == "" ? "" : ": " last)); next }
        /^#/ { sec = substr($0, 2); last = ""; next }
        NF { last = $0 }
        sec == "state" && /does not exist/ { none = 1; next }
        none && (sec == "state" || sec == "committed") { next }
        /^Error:/ || /^Error occurred/ || /Skip getting offsets/ { err($0); next }
        sec == "state" && $1 == group && num($NF) { state = $(NF - 1); members = $NF }
        sec == "committed" && $1 == group && $2 == topic && num($3) {
            if (num($4)) c[$3] = $4; else if ($4 != "-") err("cannot read the committed offset: " $0)
            see($3) }
        sec == "start" || sec == "at" || sec == "end" {
            if (split($0, a, ":") == 3 && a[1] == topic && num(a[2])) { see(a[2]); if (num(a[3])) v[sec, a[2]] = a[3] } }
        function see(p) { p += 0; seen[p] = 1; if (p + 1 > n) n = p + 1 }
        END {
            if (!complete) err("the output of the Kafka tools is cut off")
            if (none) { print "nogroup"; exit }
            if (state == "") err("the state of group " group " cannot be read")
            if (all && !n) err("topic " topic " has no partitions")
            for (p = 0; p < n; p++) if (all && (!seen[p] || !(("start", p) in v) || !(("end", p) in v)))
                err("partition " p " cannot be read (no leader?)")
            if (bad) { print "error " first; exit }
            print "state " state " " members
            for (p = 0; p < n; p++) if (all || (p in c))
                print "part", p, (p in c ? c[p] : "-"), (all ? v["start", p] : "-"), (all ? v["end", p] : "-"), (("at", p) in v ? v["at", p] : "-")
        }')
    case $facts in
        nogroup*) die "$bad" "group '$group' does not exist (--group). If it is the right name, nothing was ever committed: Connect starts with the oldest record by itself, no reset is needed. $nothing" ;;
        error*) die "$bad" "${facts#error }. $nothing" ;;
        state*) ;;
        *) die "$bad" "unexpected output of the Kafka tools. $nothing" ;;
    esac
}
bad=5   # the exit status when Kafka cannot be read; 6 once the reset was sent
probe "$COMMITTED
$OFFSETS" 1
_x=$(printf '%s\n' "$facts" | awk '$1 == "part" && $3 != "-" && $3 + 0 > $5 + 0 {printf " %s (%s, end %s)", $2, $3, $5}')
[ -z "$_x" ] || die 5 "committed offsets beyond the end of the log, partition:$_x. Was the topic created again? $nothing"

# ------------------------------------------------------------------ --caught-up
if [ "$caught" = 1 ]; then
    dlq_up   # it writes old rows to the topic, with new Kafka times
    printf 'partition\tcommitted\tneeded\tpast\n'
    printf '%s\n' "$facts" | awk '$1 == "part" {
        need = $6 == "-" ? $5 : $6
        past = ($3 == "-" ? $4 == $5 : $3 + 0 >= need + 0)
        printf "%s\t%s\t%s\t%s\n", $2, $3, need, past ? "yes" : "no" }'
    behind=$(printf '%s\n' "$facts" | awk '$1 == "part" { need = $6 == "-" ? $5 : $6
        if (!($3 == "-" ? $4 == $5 : $3 + 0 >= need + 0)) printf " %s", $2 }')
    why=""
    [ "$end" -le "$open_hour" ] || why="$why The last hour has not ended ($tz)."
    [ "$end" -gt "$open_hour" ] || [ "$now" -ge "$at" ] || why="$why The range ended less than $margin minutes ago: late records may still come."
    [ -z "$behind" ] || why="$why Not past, partition:$behind."
    [ -z "$up" ] || why="$why A DLQ replay is running: $(echo $up)."
    if [ -n "$why" ]; then
        say "NOT YET for $from to $to ($tz).$why Run this again later. No offset was changed."
        exit 1
    fi
    # The sink can send an INSERT again as long as ClickHouse would recognise it. That window is a setting of the table
    # on each server (ALTER ... MODIFY SETTING is not replicated), or else the server's default: the longest counts.
    _w=replicated_deduplication_window_seconds
    windows=$(ch "SELECT rep, n, d, e FROM clusterAllReplicas('{cluster}', view(SELECT getMacro('replica') AS rep, engine_full AS e,
                    (SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster') AND host_name != '$lost') AS n,
                    (SELECT value FROM system.replicated_merge_tree_settings WHERE name = '$_w') AS d
                    FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local'))
                  WHERE rep != '$lost' SETTINGS skip_unavailable_shards = $([ -n "$lost" ] && echo 1 || echo 0) FORMAT TSVRaw") &&
        window=$(printf '%s\n' "$windows" | awk -F'\t' -v w="$_w" '
            { v = $3; if (match($4, w " *= *[0-9]+")) { v = substr($4, RSTART, RLENGTH); sub(/.*= */, "", v) }
              if (v !~ /^[0-9]+$/ || length(v) > 9) bad = 1
              if (v + 0 > max) max = v + 0; want = $2 }
            END { if (bad || !NR || NR != want) exit 1; print max }') ||
        die 5 "every partition has passed $from to $to, but the deduplication window of sanzu.flows_local ($_w) cannot be read on every server, so the time from which a rebuild is allowed is not known. $nothing"
    wait_s=3600 span="60 minutes from now"
    if [ "$window" -gt 3600 ]; then
        wait_s=$window
        [ $((window % 3600)) = 0 ] && span="$((window / 3600)) h" || span="$(((window + 59) / 60)) minutes"
        span="$span from now, the deduplication window of flows_local"
    fi
    when=$(ch "SELECT formatDateTime(now() + toIntervalSecond($wait_s), '%Y-%m-%d %H:%i:%S') FORMAT TSVRaw") && [ -n "$when" ] || die 5 "cannot read the time of ClickHouse. $nothing"
    say "PAST: every partition has passed $from to $to ($tz)."
    say "A rebuild of rollups for these hours while Connect runs is allowed from $when ($tz), $span, if no DLQ replay is started before it is done."
    exit 0
fi

# ------------------------------------------------------------------ the plan
nobody() { # exit 3 unless the group has no member
    _s=$(printf '%s\n' "$facts" | sed -n 's/^state //p')
    [ "${_s##* }" = 0 ] || die "$1" "group '$group' still has ${_s##* } member(s), state ${_s% *}. A killed Connect leaves one for about a minute: wait, then run this again. If it stays, something else uses the group. $nothing"
}
nobody 3
# kept=1: the age alone shows that Kafka has deleted no record of the wanted time. Not when the topic has a limit in bytes or
# its retention cannot be read. At most 48 h are trusted, the shipped retention: a longer one may have been set only
# after shorter retention had deleted something. 5 minutes for clocks that differ.
retention
kept=0
case $ret_bytes/$ret_ms in
    -1/-1) ret_s=172800 ;;
    -1/[0-9]*) ret_s=$(printf '%s\n' "$ret_ms" | awk '{v = int($1 / 1000); printf "%d", (v > 172800 ? 172800 : v)}') ;;
    *) ret_s=0 ;;
esac
[ "$at" -le $((now - ret_s + 300)) ] || kept=1
# plan P COMMITTED START END TARGET READ_AGAIN, gone P WHY. AT = START with START above 0: the oldest record left is already
# of the wanted time, so records of that time may have been deleted before it, unless they are too young for that (kept).
# The same for an emptied partition.
plan=$(printf '%s\n' "$facts" | awk -v kept="$kept" '$1 == "part" {
    p = $2; c = $3; s = $4 + 0; e = $5 + 0; at = $6 == "-" ? e : $6 + 0
    cur = c == "-" ? s : c + 0
    target = cur < at ? cur : at
    if (c != "-" && cur < s) print "gone", p, "the records from offset " c " up to " $4 " were never read and are deleted"
    else if (!kept && s > 0 && at == s) print "gone", p, (s == e ? "empty, " : "") "everything before offset " $4 " is deleted, and that may include records of the wanted time"
    if (target < s) target = s
    # %.0f: some awks print a number above 2^31 as 2.1e+09
    again = sprintf("%.0f", cur > target ? cur - target : 0); target = sprintf("%.0f", target)
    if (c == "-") again = "-"
    if (c == "-" && e == 0) target = "-"
    print "plan", p, c, $4, $5, target, again }')
printf 'partition\tcommitted\tlog_start\tlog_end\ttarget\tread_again\n'
printf '%s\n' "$plan" | sed -n 's/^plan //p' | tr ' ' '\t'
gone=$(printf '%s\n' "$plan" | sed -n 's/^gone \([0-9]*\) /  partition \1: /p')
if [ -n "$gone" ]; then
    [ "$accept" = 1 ] || die 4 "Kafka no longer has, or cannot show that it still has, every record from $from on:
$gone
Nothing deleted yet? Then do not delete this hour: its rows may not come back. Try a later --from and delete only from there.
Already deleted or lost: run this again with --accept-deleted to get back what Kafka still has. $nothing"
    say "WARN: --accept-deleted: going on without the records that Kafka has deleted:
$gone"
fi
total=$(printf '%s\n' "$plan" | awk '$1 == "plan" {if ($7 != "-") a += $7; if ($6 != "-") b += $5 - $6} END {printf "%.0f records are read again, %.0f in all up to the end of the log", a, b}')
if [ "$apply" = 0 ]; then
    say "PLAN for $from ($tz), group $group on $topic: $total. Nothing changed. To set these offsets, run the same command with --apply."
    exit 0
fi

# ------------------------------------------------------------------ apply, then read back
csv=$(printf '%s\n' "$plan" | awk -v t="$topic" '$1 == "plan" && $6 != "-" {print t "," $2 "," $6}')
[ -n "$csv" ] || { say "topic $topic is empty: nothing to set."; exit 0; }
connect_at_zero
bad=6 nothing="The reset may or may not have been made. Do NOT start Connect. Run this again."
probe "cat >\"\$D/offsets.csv\" <<'SANZU_EOF'
$csv
SANZU_EOF
echo '#reset'; t kafka-consumer-groups.sh --group $group --reset-offsets --from-file \"\$D/offsets.csv\" --execute 2>&1; echo \"#rc \$?\"
$COMMITTED" 0
wrong=$(printf '%s\n%s\n' "$facts" "$plan" | awk '$1 == "part" {got[$2] = $3}
    $1 == "plan" && $6 != "-" && got[$2] != $6 {printf " %s (want %s, is %s)", $2, $6, ($2 in got ? got[$2] : "none")}')
[ -z "$wrong" ] || die 6 "the offsets read back differ, partition:$wrong. $nothing"
nobody 6
say "SET and read back for $from ($tz), group $group on $topic: $total."
say "Next: start Connect, but only after clickhouse/raise_generation.sh has ended with status 0. Then wait until --caught-up says PAST, and run the two checks (docs/operations-runbook.md)."
