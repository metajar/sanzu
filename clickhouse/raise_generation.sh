#!/bin/sh
# Raise the generation of the exactly-once sink (sanzu.sink_generation, migration 0217; docs/delivery.md).
#
# When: after rows of sanzu.flows or of a table its views fill were deleted, dropped, detached or truncated for
# a day that Connect still writes or will replay; after a restore; after a replica was lost with data on it.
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
#                         For a server that comes back: bring it back instead. Also with --check
#   --check               raise nothing: print what every replica holds (replica, generation, usable from), compare
#                         that with raw and the servers' clocks with each other, then run
#                         the checks. The table comes first, so it also shows while Connect runs. Use it after a
#                         crash, a power failure or a restore
#   -h, --help
#
# It refuses to raise unless Connect and the DLQ replay are stopped, every replica answers and none runs an
# INSERT by sanzu_ingest. The new generation is the highest of: the unix time, the table's highest + 1, the highest in the
# raw flows + 1 (if raw cannot be read within 60 s it warns and raises without it). On success the only line on stdout is the new generation; messages go to stderr.
# --check prints nothing on stdout.
#
# Exit status:
#   0  raised, and every replica of every shard shows it (--check: all checks passed, all replicas agree)
#   2  usage, or a needed tool is missing
#   3  Connect or a DLQ replay is not at 0: nothing raised
#   4  an INSERT by sanzu_ingest is running: nothing raised
#   5  a check could not be made (a replica down or read-only, no migration 0217, no access): nothing raised.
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

# ------------------------------------------------------------------ where ClickHouse is, and Connect at 0
open_clickhouse
# connect_at_zero: exit 3 if anything that writes as sanzu_ingest is up. Called again right before the raise.
if [ "$mode" = docker ]; then
    connect_at_zero() {
        # running, paused and restarting containers: docker ps without -a lists all three
        _up=$(docker ps --format '{{.Names}}' --filter "label=com.docker.compose.project=$project" \
            --filter "label=com.docker.compose.service=connect") || die 5 "docker ps failed"
        [ -z "$_up" ] || die 3 "Connect is not stopped: $(echo $_up). Run docker compose ... stop connect. Nothing raised."
        # make dlq-replay runs the Connect image outside Compose, on the stack's network
        _up=$(docker ps --format '{{.Names}} {{.Image}}' --filter "network=${project}_default") || die 5 "docker ps failed"
        _up=$(echo "$_up" | sed -n 's/ [^ ]*sanzu-connect[^ ]*$//p')
        [ -z "$_up" ] || die 3 "a container with the Connect image runs on the stack's network (a DLQ replay?): $(echo $_up). Nothing raised."
    }
else
    connect_at_zero() {
        _n=$(k get "$dep" -o 'jsonpath={.spec.replicas}') || die 5 "kubectl get $dep failed"
        [ "$_n" = 0 ] || die 3 "$dep has replicas: $_n. Run kubectl -n $ns scale $dep --replicas=0. Nothing raised."
        # Terminating pods are listed too, and may still be inserting
        for _c in connect dlq-replay; do
            _up=$(k get pods -l "$sel=$_c" --field-selector 'status.phase!=Succeeded,status.phase!=Failed' -o name) || die 5 "kubectl get pods failed"
            [ -z "$_up" ] || die 3 "$_c pods still exist: $(echo $_up). Wait until they are gone. Nothing raised."
        done
    }
fi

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
state=$(ch "SELECT count(), uniqExact(zookeeper_path), countIf(is_readonly)
            FROM clusterAllReplicas('{cluster}', view(SELECT getMacro('replica') AS rep, zookeeper_path, is_readonly
                 FROM system.replicas WHERE database = 'sanzu' AND table = 'sink_generation'))
            WHERE $NOT_LOST $ALL FORMAT TSV" | tr '\t' ' ') || state=""
[ -n "$state" ] || die 5 "cannot read system.replicas on all $want replicas (one down?). Nothing raised. $([ -n "$lost" ] || echo "$LOST_HINT")"
[ "$state" = "$want 1 0" ] || die 5 "sanzu.sink_generation must be on all $want replicas, under one Keeper path, none read-only;" \
    "found (replicas, paths, read-only): $state. Has migration 0217 run? Nothing raised."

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
