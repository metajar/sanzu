#!/bin/sh
# Compare raw flows with all five tables filled from them, for exactly the hours given, on every replica.
# Read-only. The check at the end of a delete-and-replay, and after a restore or a lost replica: the alert
# SanzuRollupMismatch can take 15 hours to look at an older hour and never looks past 49 hours.
#
# Usage:
#   clickhouse/verify_rollups.sh --docker [--project NAME] --from 'YYYY-MM-DD HH:00' --to 'YYYY-MM-DD HH:00'
#   clickhouse/verify_rollups.sh --helm --namespace NS --release NAME --from ... --to ...
#
#   --from, --to          whole hours in the ClickHouse server's time zone (UTC as shipped), --to exclusive. Only
#                         hours that have ended, not older than 6 days (flows_1m keeps 7)
#   --recheck-seconds N   compare a differing hour again after N seconds (default 15): an INSERT or a part on
#                         its way to a replica is gone by then
#   --dropped-replica HOST   compare without the server HOST, which is lost for good; same conditions as for
#                         raise_generation.sh (it does not answer, all others do, Keeper no longer lists it)
#   --project, --chi, --secret   as for raise_generation.sh
#   -h, --help
#
# Compared per replica, hour and exporter:
#   flows_1m, flows_5m, flows_1h              flows, bytes, packets: exact
#   flows_distinct_5m, flows_distinct_1h      distinct source and destination addresses: the sketch of raw and
#                                             the stored one are equal when they hold the same addresses
# What a result means:
#   A sketch counts an address once, so it can only show a SHORTFALL (or rows deleted from raw alone). It
#   cannot show a double: rows stored twice in it change nothing, and nothing is wrong with it then.
#   A double, in raw or in a rollup, shows only in flows_1m, flows_5m and flows_1h. If raw AND these hold the
#   same rows twice, everything agrees: only the provenance audit finds that
#   (clickhouse/audit/provenance.py, docs/schema.md).
# Hours from before the sketch tables existed (upgrade from 0.1.1) differ in the sketches by design.
#
# Output: a line per difference on stdout (tab-separated, with a header): hour, replica, table, exporter, then
# raw minus table: flows, bytes, packets; for a sketch src_addrs, dst_addrs, 0. Messages go to stderr.
#
# Exit status:
#   0  every hour compared on every replica, no difference
#   1  differences
#   2  usage, or a needed tool is missing
#   4  no difference, but at least one hour has no row at all on any replica, neither in raw nor in the five tables: they
#      are named. Nothing was compared there. With differences as well: 1, and the hours are named too
#   5  could not check: a replica does not answer, or an hour is still changing
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
mode="" project="" ns="" release="" chi="" secret="" from="" to="" recheck=15 lost="" nothing="Nothing compared."

say() { echo "verify_rollups: $*" >&2; }
die() { _c=$1; shift; echo "verify_rollups: ERROR: $*" >&2; exit "$_c"; }
usage() { sed -n '2,/^set -eu$/{/^set -eu$/d;s/^# \{0,1\}//;p;}' "$0"; }
. "$ROOT/clickhouse/operator_lib.sh"

while [ $# -gt 0 ]; do
    case $1 in
        --docker) mode=${mode:+both}; mode=${mode:-docker} ;;
        --helm) mode=${mode:+both}; mode=${mode:-helm} ;;
        -h|--help) usage; exit 0 ;;
        --project|--namespace|--release|--chi|--secret|--from|--to|--recheck-seconds|--dropped-replica)
            [ $# -ge 2 ] || die 2 "$1 needs a value"
            case $1 in
                --project) project=$2 ;;
                --namespace) ns=$2 ;;
                --release) release=$2 ;;
                --chi) chi=$2 ;;
                --secret) secret=$2 ;;
                --from) from=$2 ;;
                --to) to=$2 ;;
                --recheck-seconds) recheck=$2 ;;
                --dropped-replica)
                    [ -z "$lost" ] && [ -n "$2" ] || die 2 "--dropped-replica needs one host name, and can be given once"
                    lost=$2 ;;
            esac
            shift ;;
        *) die 2 "unknown argument '$1' (--help)" ;;
    esac
    shift
done
for t in "$from" "$to"; do
    case $t in
        [0-9][0-9][0-9][0-9]-[01][0-9]-[0-3][0-9]\ [0-2][0-9]:00) ;;
        *) die 2 "--from and --to must be whole hours, 'YYYY-MM-DD HH:00' (got '$t')" ;;
    esac
done
is_number "$recheck" || die 2 "--recheck-seconds must be a number"
check_lost_name
check_target
open_clickhouse

replicas_wanted
span=$(ch "SELECT toUnixTimestamp(toDateTime('$from:00')), toUnixTimestamp(toDateTime('$to:00')),
                  toUnixTimestamp(toStartOfHour(now())), toUnixTimestamp(now() - INTERVAL 6 DAY), timezone() FORMAT TSV" | tr '\t' ' ') || span=""
# shellcheck disable=SC2086
set -- $span
[ $# = 5 ] || die 5 "ClickHouse cannot read --from '$from' / --to '$to'"
first=$1 end=$2 tz=$5
[ "$first" -lt "$end" ] || die 2 "--from must be before --to"
[ "$end" -le "$3" ] || die 2 "--to is after the last hour that has ended ($tz): an open hour always differs for moments"
[ "$first" -ge "$4" ] || die 2 "--from is more than 6 days ago: flows_1m expires after 7 days and would differ"

RAW="count() AS f, sum(bytes) AS b, sum(packets) AS p, uniqCombined64(14)(src_addr) AS s, uniqCombined64(14)(dst_addr) AS d"
# compare UNIX_HOUR: one line "#  replica  raw rows  rows or states stored" per replica (it answered, also
# without data), and one per difference. Fails if a replica does not answer.
compare() {
    _in="time_received >= toDateTime($1) AND time_received < toDateTime($1 + 3600)"
    _add="" _n=""
    for _t in flows_1m flows_5m flows_1h; do
        _add="$_add UNION ALL SELECT '$_t', exporter_address, 0, 0, 0, sum(flow_count), sum(bytes), sum(packets) FROM sanzu.${_t}_local WHERE $_in GROUP BY exporter_address"
        _n="$_n + (SELECT count() FROM sanzu.${_t}_local WHERE $_in)"
    done
    for _t in flows_distinct_5m flows_distinct_1h; do
        _add="$_add UNION ALL SELECT '$_t', exporter_address, 0, 0, 0, uniqCombined64Merge(14)(src_addrs), uniqCombined64Merge(14)(dst_addrs), 0 FROM sanzu.${_t}_local WHERE $_in GROUP BY exporter_address"
        _n="$_n + (SELECT count() FROM sanzu.${_t}_local WHERE $_in)"
    done
    ch "SELECT * FROM clusterAllReplicas('{cluster}', view(
          SELECT if(getMacro('replica') = '$lost', '#lost', '#') AS hour, hostName() AS replica, toString(count()) AS tab, toString(0 $_n) AS exporter,
                 toInt64(0) AS d1, toInt64(0) AS d2, toInt64(0) AS d3 FROM sanzu.flows_local WHERE $_in
          UNION ALL
          SELECT toString(toDateTime($1)), hostName(), t, toString(e),
                 toInt64(sum(r1)) - toInt64(sum(u1)) AS x1, toInt64(sum(r2)) - toInt64(sum(u2)) AS x2, toInt64(sum(r3)) - toInt64(sum(u3)) AS x3
          FROM (
            SELECT m.1 AS t, e, m.2 AS r1, m.3 AS r2, m.4 AS r3, 0 AS u1, 0 AS u2, 0 AS u3
            FROM (SELECT exporter_address AS e, $RAW FROM sanzu.flows_local WHERE $_in GROUP BY exporter_address)
            ARRAY JOIN [('flows_1m', f, b, p), ('flows_5m', f, b, p), ('flows_1h', f, b, p),
                        ('flows_distinct_5m', s, d, toUInt64(0)), ('flows_distinct_1h', s, d, toUInt64(0))] AS m
            $_add)
          GROUP BY t, e HAVING x1 != 0 OR x2 != 0 OR x3 != 0))
        ORDER BY hour, replica, tab, exporter
        $ALL, max_threads = 2 FORMAT TSV"
}
checked() { # checked HOUR: compare into $out, and every replica must have answered
    out=$(compare "$1") || die 5 "the comparison failed; does every replica answer?$([ -n "$lost" ] || echo " $LOST_HINT")"
    ! printf '%s\n' "$out" | grep -q '^#lost' || die 5 "$lost answers: it is not lost"
    _a=$(printf '%s\n' "$out" | grep -c '^#' || true)
    [ "$_a" = "$want" ] || die 5 "$_a of $want replicas answered"
}

tab=$(printf '\t')
hours=0 rows=0 bad=0 diffs=0 changing=0 doubles=0 empty=""
h=$first
while [ "$h" -lt "$end" ]; do
    checked "$h"
    d=$(printf '%s\n' "$out" | grep -v '^#' || true)
    if [ -n "$d" ]; then
        sleep "$recheck"
        d1=$d
        checked "$h"
        d=$(printf '%s\n' "$out" | grep -v '^#' || true)
        [ -z "$d" ] || [ "$d" = "$d1" ] || changing=$((changing + 1))
    fi
    r=$(printf '%s\n' "$out" | awk -F"$tab" '/^#/ {n += $3} END {printf "%.0f", n}')
    s=$(printf '%s\n' "$out" | awk -F"$tab" '/^#/ {n += $4} END {printf "%.0f", n}')
    rows=$((rows + r))
    if [ "$r$s" = 00 ]; then
        _h=$(ch "SELECT formatDateTime(toDateTime($h), '%Y-%m-%d %H:00') FORMAT TSVRaw") || die 5 "ClickHouse does not answer any more"
        empty="$empty
  $_h"
    fi
    if [ -n "$d" ]; then
        [ "$bad" != 0 ] || printf 'hour\treplica\ttable\texporter\traw_minus_table_1\traw_minus_table_2\traw_minus_table_3\n'
        bad=$((bad + 1))
        diffs=$((diffs + $(printf '%s\n' "$d" | grep -c .)))
        printf '%s\n' "$d"
        ! printf '%s\n' "$d" | grep -q "${tab}flows_1[mh]$tab\|${tab}flows_5m$tab" || doubles=1
    fi
    hours=$((hours + 1)); h=$((h + 3600))
done

without="${lost:+ Left out: $lost.}"
NOTE="A sketch (flows_distinct_*) can only show a shortfall, never a double; a double shows only in flows_1m, flows_5m and flows_1h, and one in raw and all of these alike only in the provenance audit."
[ "$changing" = 0 ] || die 5 "$changing hour(s) differ and are still changing (an INSERT, a replica catching up): wait, then run this again"
[ -z "$empty" ] || say "NOTHING THERE: no row in raw and none in the five tables, on any replica, in these hours ($tz):$empty"
if [ "$bad" != 0 ]; then
    say "DIFFERENT: $diffs difference(s) in $bad of $hours hour(s), $want replica(s) ($tz).$without Positive: the table is short; negative: it holds more than raw."
    [ "$doubles" = 1 ] || say "Only the sketches differ. Expected for hours from before they existed (upgrade from 0.1.1)."
    say "$NOTE"
    exit 1
fi
if [ -n "$empty" ]; then
    say "No difference in the other hours, but the check has not passed: after a delete the replay has not stored these hours (yet). Are the hours right?"
    exit 4
fi
say "OK: raw = flows_1m, flows_5m, flows_1h, flows_distinct_5m, flows_distinct_1h in $hours hour(s), $rows raw rows over $want replica(s), $from to $to ($tz).$without"
say "$NOTE"
