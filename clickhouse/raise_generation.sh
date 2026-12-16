#!/bin/sh
# Raise the generation of the exactly-once sink (sanzu.sink_generation, migration 0217; docs/delivery.md).
#
# When, always before Connect is started again:
#   - rows of raw (sanzu.flows, flows_local) were deleted, dropped, detached or truncated, whatever the
#     reason and the day
#   - rows of a table the views fill were deleted and NOT rebuilt from raw, while Connect writes or replays that day
#   - after a restore; after a replica was lost with data on it
# Not needed for the rebuild of a rollup from raw (docs/rollups.md), which deletes and inserts again, if the hours
# have ended, every partition's committed offset is past their last record, and 60 minutes (or the
# deduplication window of flows_local, if that is longer) have gone by since:
# clickhouse/replay_offsets.sh --caught-up checks the first two and prints the time. Otherwise rebuild with Connect at 0, then raise.
# Do the delete first, with Connect at 0, then run this, then start Connect. Until --wait-minutes have passed
# Connect runs but holds: it inserts nothing, then goes on from Kafka.
#
# Usage:
#   clickhouse/raise_generation.sh --docker [--project NAME] --reason TEXT [options]
#   clickhouse/raise_generation.sh --helm --namespace NS --release NAME --reason TEXT [options]
#
#   --docker              the Docker stack. Stop Connect first: docker compose ... stop connect
#     --project NAME      Compose project (default: COMPOSE_PROJECT_NAME, from the environment or ./.env
#                         (ENV_FILE), else docker)
#   --helm                a Helm release, through kubectl (its current context). Scale Connect to 0 first:
#                         kubectl -n NS scale deploy/RELEASE-connect --replicas=0
#     --namespace NS, --release NAME
#     --chi NAME          ClickHouseInstallation (default: found by the fullname; needed with clickhouse.name)
#     --secret NAME       Secret with admin-password (default <fullname>-clickhouse-users; needed with
#                         clickhouse.auth.existingSecret)
#   --reason TEXT         why, stored in the table (required)
#   --wait-minutes N      the new generation is usable N minutes from now (default 15, 0 to 1440). 15 covers an
#                         INSERT of the old generation that is still on its way. 0 is for tests only
#   --confirm-seconds N   how long to wait until every replica shows the new generation (default 60)
#   --dropped-replica HOST
#                         raise although the server HOST (its name in system.clusters) is lost for good. Only if it does
#                         not answer, every other server does, and Keeper no longer lists HOST for any of the seven
#                         replicated tables; a refusal prints the SYSTEM DROP REPLICA commands that are missing.
#                         For a server that comes back: bring it back instead. Also with --check.
#                         If HOST answers but lacks tables (it came back with an empty disk) nothing is raised either (5):
#                         it prints the same commands for the tables HOST lacks, and what to run after them. It
#                         prints none if HOST has any row
#   --check               raise nothing: print what every replica holds (replica, generation, usable from), compare
#                         that with raw and the servers' clocks with each other, then run
#                         the checks. The table comes first, so it also shows while Connect runs. Use it after a
#                         crash, a power failure or a restore
#   -h, --help
#
# It refuses to raise unless Connect and the DLQ replay are stopped, every replica answers, none has one of the seven
# replicated tables (six flow tables, sink_generation) read-only and none runs an INSERT by sanzu_ingest. The new generation is the highest of: the unix time, the table's highest + 1, the highest in the
# raw flows + 1 (if raw cannot be read within 60 s it warns and raises without it). On success the only line on stdout is the new generation; messages go to stderr.
# --check prints nothing on stdout.
#
# After a raise it prints (stderr) the clickhouse/verify_rollups.sh command to run next, and from when. A stop can cut
# off an INSERT after raw has its rows and before every rollup has them; after a raise the sink does not repair that.
# The hours are those of the last rows that each Kafka partition got, read from raw: with a backlog they are older
# than the stop. If they cannot be read, the command has FROM and TO to fill in; the raise is as good, the status 0.
#
# Exit status:
#   0  raised, and every replica of every shard shows it (--check: all checks passed, all replicas agree)
#   2  usage, or a needed tool is missing
#   3  Connect or a DLQ replay is not at 0: nothing raised
#   4  an INSERT by sanzu_ingest is running: nothing raised
#   5  a check could not be made (a replica down, no migration 0217, no access), or one of the seven replicated
#      tables is read-only on a server; the message names both: nothing raised.
#      With --dropped-replica also: a condition of that flag does not hold
#      also: the servers' clocks differ by more than 60 s (over 5 s is a warning). --check says so before 3
#      --check only, and before 3: replicas show different generations, or raw flows hold units of a higher
#      generation than the table (a raise was lost). A raise is the repair and is not refused for these
#   6  the INSERT was sent, but not every replica is known to show it: do NOT start Connect; repair the replica
#      and run this again (one more raise does no harm)
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
mode="" project="" ns="" release="" chi="" secret="" reason="" wait_min=15 confirm=60 check=0 lost="" nothing="Nothing raised."

say() { echo "raise_generation: $*" >&2; }
opts="" # the options that say where, for the commands printed at the end
die() { _c=$1; shift; echo "raise_generation: ERROR: $*" >&2; exit "$_c"; }
usage() { sed -n '2,/^set -eu$/{/^set -eu$/d;s/^# \{0,1\}//;p;}' "$0"; }
. "$ROOT/clickhouse/operator_lib.sh"

while [ $# -gt 0 ]; do
    case $1 in
        --docker) mode=${mode:+both}; mode=${mode:-docker} ;;
        --helm) mode=${mode:+both}; mode=${mode:-helm} ;;
        --check) check=1 ;;
        -h|--help) usage; exit 0 ;;
        --project|--namespace|--release|--chi|--secret|--reason|--wait-minutes|--confirm-seconds|--dropped-replica)
            [ $# -ge 2 ] || die 2 "$1 needs a value"
            case $1 in --namespace|--release|--chi|--secret|--dropped-replica) opts="$opts $1 $2" ;; esac
            case $1 in
                --project) project=$2 ;;
                --namespace) ns=$2 ;;
                --release) release=$2 ;;
                --chi) chi=$2 ;;
                --secret) secret=$2 ;;
                --reason) reason=$2 ;;
                --wait-minutes) wait_min=$2 ;;
                --confirm-seconds) confirm=$2 ;;
                --dropped-replica)
                    [ -z "$lost" ] && [ -n "$2" ] || die 2 "--dropped-replica needs one host name, and can be given once"
                    lost=$2 ;;
            esac
            shift ;;
        *) die 2 "unknown argument '$1' (--help)" ;;
    esac
    shift
done
[ "$check" = 1 ] || [ -n "$reason" ] || die 2 "--reason is required"
# Passed as a query parameter, which ClickHouse reads with escapes.
case $reason in *\\*) die 2 "--reason must not contain a backslash" ;; esac
[ "$(printf %s "$reason" | tr -d '[:cntrl:]')" = "$reason" ] || die 2 "--reason must be one line without control characters"
is_number "$wait_min" && [ "$wait_min" -le 1440 ] || die 2 "--wait-minutes must be a number from 0 to 1440"
is_number "$confirm" && [ "$confirm" -ge 1 ] || die 2 "--confirm-seconds must be a number above 0"
check_lost_name
[ -z "$lost" ] || reason="$reason (without $lost)"
check_target
[ "$mode" = helm ] || opts=" --project $project$opts"

# ------------------------------------------------------------------ where ClickHouse is, and Connect at 0
open_clickhouse
# connect_at_zero (operator_lib.sh) is called again right before the raise

# ------------------------------------------------------------------ --check: what every replica holds
# read_raw: $raw = the highest generation in the raw flows of any replica. The projection prov_units has sanzu_unit
# as a key: no scan of raw
read_raw() {
    raw=$(ch "SELECT count(), max(r) FROM clusterAllReplicas('{cluster}', view(
                SELECT getMacro('replica') AS rep, max(bitShiftRight(u, 32)) AS r FROM (SELECT sanzu_unit AS u FROM sanzu.flows_local GROUP BY u)))
              WHERE $NOT_LOST $ALL, max_execution_time = 60 FORMAT TSV" | tr '\t' ' ') || return 1
    [ "${raw%% *}" = "$want" ] || return 1
    raw=${raw#* }
    case $raw in ''|*[!0-9]*) return 1 ;; esac   # is_number is for options: five digits at most
}
show_generations() {
    # here a replica that does not answer is left out, to show the others; the count says that one is missing
    held=$(ch "SELECT h, g, if(g = 0, '0', toString(u)) FROM clusterAllReplicas('{cluster}', view(
                 SELECT getMacro('replica') AS rep, hostName() AS h, max(gen) AS g, argMax(usable_from, (gen, usable_from)) AS u FROM sanzu.sink_generation))
               WHERE $NOT_LOST ORDER BY h SETTINGS skip_unavailable_shards = 1 FORMAT TSV") || die 5 "cannot read sanzu.sink_generation. Has migration 0217 run? Nothing raised."
    n=$(printf '%s\n' "$held" | grep -c . || true)
    say "$n of $want replica(s) answer (replica, generation, usable from):"
    [ -z "$held" ] || printf '%s\n' "$held" >&2
    if [ "$n" != "$want" ]; then
        die 5 "$((want - n)) replica(s) do not answer or lack the table. The cluster has: $(echo $listed). Nothing raised." \
            "${lost:+$lost is left out already.}" "$([ -n "$lost" ] || echo "$LOST_HINT")"
    fi
    top=$(printf '%s\n' "$held" | awk -F'\t' '$2 > m {m = $2} END {printf "%.0f", m}')
    behind=$(printf '%s\n' "$held" | awk -F'\t' -v m="$top" '$2 < m {print $1}')
    [ -z "$behind" ] || die 5 "the replicas show different generations. The highest is $top; behind: $(echo $behind)." \
        "Look at system.replicas and system.replication_queue for sanzu.sink_generation there; if it does not catch up, stop Connect and raise again. Nothing raised."
    read_raw || die 5 "cannot read the highest generation in raw (sanzu.flows_local) on every replica. Nothing raised."
    [ "$raw" -le "$top" ] || die 5 "raw flows hold units of generation $raw, but the table only shows $top: a raise was lost." \
        "Stop Connect and raise again. Nothing raised."
    say "all replicas show generation $top; the highest in raw is $raw. If every replica lost the last raise and nothing was inserted under it, this looks the same: compare $top with the generation the last raise printed."
}
# The generation is a server's unix time, and each server compares usable_from with its own clock; the sink assumes at
# most one minute between them. Every replica reads its clock in one query, which also times itself: a late answer
# looks like a clock ahead, but by no more than the query took, so that time is taken off. Slow query: measure again.
check_clocks() {
    for _try in 1 2 3; do
        clocks=$(ch "SELECT greatest(0, spread - took), took, times, n FROM (
                       SELECT count() AS n, max(ms) - min(ms) AS spread, toUnixTimestamp64Milli(nowInBlock64(3)) - toUnixTimestamp64Milli(now64(3)) AS took,
                              arrayStringConcat(arraySort(groupArray(h || ' ' || toString(t))), ', ') AS times
                       FROM (SELECT h, t, toUnixTimestamp64Milli(t) AS ms FROM clusterAllReplicas('{cluster}', view(
                               SELECT getMacro('replica') AS rep, hostName() AS h, nowInBlock64(3) AS t)) WHERE $NOT_LOST)) $ALL FORMAT TSV") &&
            [ "$(echo "$clocks" | cut -f 4)" = "$want" ] || die 5 "cannot read the clock of every replica. Nothing raised."
        times=$(echo "$clocks" | cut -f 3); took=$(echo "$clocks" | cut -f 2); apart=$(echo "$clocks" | cut -f 1)
        case "$apart$took" in ''|*[!0-9]*) die 5 "unexpected answer about the clocks: '$clocks'. Nothing raised." ;; esac
        [ "$took" -gt 1000 ] || break
    done
    [ "$took" -le 1000 ] || say "WARN: reading the clocks took $took ms: they may differ by up to $((apart + 2 * took)) ms."
    [ "$apart" -le 60000 ] || die 5 "the servers' clocks differ by at least $apart ms, over 60 s: $times. Fix the clocks first. Nothing raised."
    [ "$apart" -le 5000 ] || say "WARN: the servers' clocks differ by at least $apart ms, over 5 s: $times. Fix the clocks."
}
if [ "$check" = 1 ]; then
    replicas_wanted
    show_generations
    check_clocks
fi
connect_at_zero
[ "$check" = 1 ] || replicas_wanted

# ------------------------------------------------------------------ checks in ClickHouse, on every replica
# A raise while a flow table is still read-only looks like the end of the repair and is not. One line per server, also
# from one without a read-only table.
ro=$(ch "SELECT rep, ro FROM clusterAllReplicas('{cluster}', view(
           SELECT getMacro('replica') AS rep, (SELECT arrayStringConcat(arraySort(groupArray(table)), ' ') FROM system.replicas
                  WHERE database = 'sanzu' AND is_readonly AND table IN ($_seven)) AS ro))
         WHERE $NOT_LOST ORDER BY rep $ALL FORMAT TSV") && [ "$(printf '%s\n' "$ro" | grep -c .)" = "$want" ] ||
    die 5 "cannot read system.replicas on all $want replicas (one down?). Nothing raised. $([ -n "$lost" ] || echo "$LOST_HINT")"
ro=$(printf '%s\n' "$ro" | awk -F'\t' '$2 != "" {print "  " $1 ": " $2}')
[ -z "$ro" ] || die 5 "replicated tables are read-only (server: tables):
$ro
Either the server has no Keeper session (wait, or repair Keeper), or Keeper lost what it knew about the table (SYSTEM RESTORE REPLICA).
See SanzuClickHouseReplicaReadonly in docs/operations-runbook.md BEFORE you restore. When no table is read-only, run this again. Nothing raised."

state=$(ch "SELECT count(), uniqExact(zookeeper_path), countIf(is_readonly)
            FROM clusterAllReplicas('{cluster}', view(SELECT getMacro('replica') AS rep, zookeeper_path, is_readonly
                 FROM system.replicas WHERE database = 'sanzu' AND table = 'sink_generation'))
            WHERE $NOT_LOST $ALL FORMAT TSV" | tr '\t' ' ') || state=""
[ -n "$state" ] || die 5 "cannot read system.replicas on all $want replicas (one down?). Nothing raised. $([ -n "$lost" ] || echo "$LOST_HINT")"
[ "$state" = "$want 1 0" ] || die 5 "sanzu.sink_generation must be on all $want replicas, under one Keeper path, none read-only;" \
    "found (replicas, paths, read-only): $state. Has migration 0217 run? Nothing raised. $([ -n "$lost" ] || echo "$LOST_HINT")"

[ "$check" = 1 ] || check_clocks   # --check has done it above

# A forwarded INSERT may run under another user on the receiving replica: initial_user is who sent it.
# One line per replica, also from one without an INSERT.
running=$(ch "SELECT h, q FROM clusterAllReplicas('{cluster}', view(
                SELECT getMacro('replica') AS rep, hostName() AS h, (SELECT arrayStringConcat(groupArray(query_id || ' ' || toString(round(elapsed))), ', ')
                       FROM system.processes WHERE (user = 'sanzu_ingest' OR initial_user = 'sanzu_ingest') AND query_kind = 'Insert') AS q))
              WHERE $NOT_LOST ORDER BY h $ALL FORMAT TSV") && [ "$(printf '%s\n' "$running" | grep -c .)" = "$want" ] ||
    die 5 "cannot read system.processes on every replica. Nothing raised."
running=$(printf '%s\n' "$running" | awk -F'\t' '$2 != ""')
[ -z "$running" ] || die 4 "INSERTs by sanzu_ingest are still running (replica, query_id, seconds):
$running
Wait for them to end, then run this again. Nothing raised."

# Above raw too: a raise that was lost may have been made under a clock that ran ahead. The repair does not depend on
# raw: if it cannot be read, warn and raise (--check has read it already, and stopped if it could not).
if [ "$check" = 0 ] && ! read_raw; then
    raw=0
    say "WARN: cannot read the highest generation in raw (sanzu.flows_local) on every replica; the new generation was not compared with it. Run --check once raw can be read."
fi
gen=$(ch "SELECT count(), greatest(toUInt64(toUnixTimestamp(now())), toUInt64(max(g)) + 1, toUInt64($raw) + 1)
          FROM clusterAllReplicas('{cluster}', view(SELECT getMacro('replica') AS rep, max(gen) AS g FROM sanzu.sink_generation))
          WHERE $NOT_LOST $ALL FORMAT TSV" | tr '\t' ' ') && [ "${gen%% *}" = "$want" ] ||
    die 5 "cannot read sanzu.sink_generation on every replica. Nothing raised."
gen=${gen#* }
case $gen in ''|*[!0-9]*) die 5 "unexpected new generation '$gen'. Nothing raised." ;; esac
[ "$gen" -le 4294967295 ] || die 5 "the new generation $gen does not fit UInt32. Nothing raised."

if [ "$check" = 1 ]; then
    say "checks passed on $want replica(s); the next generation would be $gen. Nothing raised (--check)."
    exit 0
fi

# ------------------------------------------------------------------ after a raise: which hours to check
# last_hours: $hours = "FROM<tab>TO" per range of hours, $tz. Status 1: not known, and $why says why.
# The sink writes one block of a Kafka partition at a time, cut by day and shard, and goes on only when its units are
# resolved. So what a stop cut off is among the last units of a partition. Per replica, partition and day the query
# gives the 4 highest units (the generation is their high half) with their highest offset and their hours, 10 minutes
# wider on both sides; only for the newest day of each partition's newest generation and the day before it. Of
# these count the ones of the partition's newest generation that end less than 20000 records (Connect's
# checkpoint_limit) below its highest offset. An older generation's offsets can be higher: a replay starts again below.
last_hours() {
    why="the query failed, or took over 60 s"
    _rows=$(ch "SELECT n, x.1, bitShiftRight(x.2, 32), x.5, toUnixTimestamp(f), toUnixTimestamp(t), formatDateTime(f, '%Y-%m-%d %H:00'), formatDateTime(t, '%Y-%m-%d %H:00'),
                       f < now() - INTERVAL 6 DAY, timezone(), toStartOfHour(toDateTime(x.3 - 600)) AS f, toStartOfHour(toDateTime(x.4 + 600)) + 3600 AS t
                FROM (SELECT n, arrayJoin(l) AS x FROM (SELECT count() AS n, groupArrayArray(a) AS l FROM clusterAllReplicas('{cluster}', view(
                  SELECT getMacro('replica') AS rep, groupArray((p, u, lo, hi, o)) AS a FROM (
                    SELECT kafka_partition AS p, toYYYYMMDD(time_received) AS d, sanzu_unit AS u,
                           toUnixTimestamp(min(time_received)) AS lo, toUnixTimestamp(max(time_received)) AS hi, max(kafka_offset) AS o
                    FROM sanzu.flows_local
                    WHERE sanzu_unit > 0 AND toYYYYMMDD(time_received) IN (
                      SELECT arrayJoin([g.2, toYYYYMMDD(YYYYMMDDToDate(g.2) - 1)]) FROM (
                        SELECT max((bitShiftRight(u, 32), d)) AS g FROM (
                          SELECT toYYYYMMDD(time_received) AS d, kafka_partition AS p, sanzu_unit AS u FROM sanzu.flows_local
                          WHERE toYYYYMMDD(time_received) >= toYYYYMMDD(now() - INTERVAL 6 DAY) AND sanzu_unit > 0 GROUP BY d, p, u)
                        GROUP BY p))
                    GROUP BY p, d, u ORDER BY u DESC LIMIT 4 BY p, d)))
                  WHERE $NOT_LOST)) $ALL, max_execution_time = 60 FORMAT TSV") || return 1
    why="raw shows no row of the exactly-once sink in the last 6 days"
    [ -n "$_rows" ] || return 1
    why="not every replica answered, or unexpectedly"
    _rows=$(printf '%s\n' "$_rows" | awk -F'\t' -v want="$want" '
        NF != 12 || $1 != want || $2 $3 $4 $5 $6 !~ /^[0-9]+$/ || $6 <= $5 ||
            $7 $8 !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:00[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:00$/ { bad = 1; exit }
        { n++; p[n] = $2; g[n] = $3 + 0; o[n] = $4 + 0; a[n] = $5 + 0; b[n] = $6 + 0; ta[n] = $7; tb[n] = $8; old[n] = $9; tz = $10
          if (!($2 in G) || g[n] > G[$2]) { G[$2] = g[n]; O[$2] = o[n] } else if (g[n] == G[$2] && o[n] > O[$2]) O[$2] = o[n] }
        END {
            if (bad) exit 1
            print tz
            for (i = 1; i <= n; i++) if (!old[i] && g[i] == G[p[i]] && o[i] + 20000 > O[p[i]] && !((a[i], b[i]) in seen)) { seen[a[i], b[i]]; s[++m] = i }
            for (i = 2; i <= m; i++) for (j = i; j > 1 && a[s[j]] < a[s[j-1]]; j--) { k = s[j]; s[j] = s[j-1]; s[j-1] = k }
            for (i = 1; i <= m; i++) {   # ranges that touch or overlap become one
                k = s[i]
                if (i > 1 && a[k] <= end) { if (b[k] > end) { end = b[k]; to = tb[k] } continue }
                if (i > 1) print from "\t" to
                from = ta[k]; to = tb[k]; end = b[k]
            }
            if (m) print from "\t" to
        }') || return 1
    tz=$(printf '%s\n' "$_rows" | head -n 1); hours=$(printf '%s\n' "$_rows" | tail -n +2)
    why="the last rows in raw are older than the 6 days that verify_rollups.sh can compare"
    [ -n "$hours" ]
}
print_next() { # what to run next. Called with || true: nothing here may change the status of a raise that succeeded
    _usable=$(printf '%s\n' "$shown" | cut -f 3 | sort | tail -n 1)
    if last_hours; then
        say "NEXT: compare the rollups with raw for the hours of the last rows that Connect stored before it stopped ($tz). If the stop cut off their INSERT, a rollup is short there, and nothing repairs it by itself."
    else
        say "NEXT: compare the rollups with raw for the hours of the last rows that Connect stored before it stopped. If the stop cut off their INSERT, a rollup is short there, and nothing repairs it by itself."
        say "WARN: these hours are NOT KNOWN: $why. Put them in for FROM and TO ('YYYY-MM-DD HH:00', TO exclusive). With a backlog they are OLDER than the stop: the time of the stop less the lag. When in doubt begin earlier; more hours cost only time."
        hours=$(printf 'FROM\tTO')
    fi
    _from=$(printf '%s\n' "$hours" | tail -n 1 | cut -f 1); _to=$(printf '%s\n' "$hours" | tail -n 1 | cut -f 2)
    _when=$_usable
    [ "$_to" = TO ] || _when=$(printf '%s\n%s\n' "$_usable" "$_to:00" | sort | tail -n 1)
    say "1. Start Connect (for a replay only after clickhouse/replay_offsets.sh --apply). From $_when on$([ "$_to" != TO ] || echo " (and after TO)"), repeat this until it ends with status 0 (PAST):"
    echo "  clickhouse/replay_offsets.sh --$mode$opts --caught-up --from '$_from' --to '$_to'" >&2
    say "2. Then run:"
    printf '%s\n' "$hours" | while IFS="$(printf '\t')" read -r _from _to; do
        echo "  clickhouse/verify_rollups.sh --$mode$opts --from '$_from' --to '$_to'" >&2
    done
    say "Status 1: rebuild the hours it names (docs/rollups.md, \"Rebuild a rollup from raw\"; with Connect running not before the time that PAST prints). Rows that were deleted or lost are no longer in raw and not counted here: check their hours as well."
}

# ------------------------------------------------------------------ raise, then confirm
connect_at_zero
ch "INSERT INTO sanzu.sink_generation (gen, usable_from, at, reason)
    SELECT {gen:UInt32}, now() + toIntervalMinute({wait:UInt32}), now(), {reason:String}" \
    "--param_gen=$gen" "--param_wait=$wait_min" "--param_reason=$reason" ||
    die 6 "the INSERT of generation $gen failed; it may or may not be stored. Do NOT start Connect. Repair, then run this again."

end=$(( $(date +%s) + confirm ))
while :; do
    # one row per replica, also from one whose table is still empty
    shown=$(ch "SELECT h, g, u FROM clusterAllReplicas('{cluster}', view(
                  SELECT getMacro('replica') AS rep, hostName() AS h, max(gen) AS g, countIf(gen = $gen) AS n,
                         argMax(usable_from, (gen, usable_from)) AS u FROM sanzu.sink_generation))
                WHERE $NOT_LOST AND n > 0 ORDER BY h $ALL FORMAT TSV") || shown=""
    [ "$(printf '%s\n' "$shown" | grep -c .)" != "$want" ] || break
    [ "$(date +%s)" -lt "$end" ] || die 6 "generation $gen is stored, but after ${confirm}s not all $want replicas show it. These do (replica, generation, usable from):
${shown:-none, or a replica does not answer}
Do NOT start Connect: the sink could work with the old generation. Repair the missing replica (system.replicas,
system.replication_queue for sanzu.sink_generation), then run this again."
    sleep 1
done
say "generation $gen on all $want replica(s) (replica, generation, usable from):"
echo "$shown" >&2
say "Connect may be started; it holds until then."
echo "$gen"
print_next || true
