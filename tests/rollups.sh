#!/bin/sh
# Rollup tables test (run after `make up`). Quiet on success; non-zero with a reason on failure.
#  (a) schema: flows_{1m,5m,1h}_local are ReplicatedSummingMergeTree with the agreed partition,
#      TTL, sort key prefix and columns (no addresses/ports) on both replicas; the Distributed
#      tables and the MVs (flows_local -> flows_R_local) exist on both replicas.
#  (b) synthetic: rows with a unique flow_type marker inserted into sanzu.flows at chosen times
#      give exact per-bucket sums in each rollup, read from the Distributed table and from each
#      replica's _local table.
#  (c) live: generator rows (not the marker) reach flows and all three rollups within LIVE_TIMEOUT.
#  (d) reconciliation (migrations 0201, 0202), on both replicas: the stored data reconciles with no
#      difference; injected drift (rows missing from 1m, extra bytes in 5m, a 1h row for an hour
#      without raw rows, drift outside the rotation, drift in the hour 48 h before the last closed
#      one) is recorded in sanzu.rollup_reconcile; the view's hour list, run for every quarter hour
#      of a simulated week, revisits every hour 48-49 h after it ends; one
#      check counts nothing, two make sanzu_rollup_mismatch_hours > 0 in Prometheus and
#      SanzuRollupMismatch pending; the rebuild SQL of docs/rollups.md clears it; its INSERT
#      without the DELETE is caught as a double count. Needs docker compose.
# Env overrides: ENV_FILE (./.env), LIVE_TIMEOUT seconds (90), SYNC_TIMEOUT seconds (30),
# PROM_TIMEOUT seconds (180).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
LIVE_TIMEOUT="${LIVE_TIMEOUT:-90}"
SYNC_TIMEOUT="${SYNC_TIMEOUT:-30}"
PROM_TIMEOUT="${PROM_TIMEOUT:-180}"

fail() { echo "rollups: FAIL: $*" >&2; exit 1; }

envget() { # envget NAME DEFAULT
    _v=""
    [ -f "$ENV_FILE" ] && _v=$(sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1)
    echo "${_v:-$2}"
}
CH_PORT=$(envget CLICKHOUSE_HTTP_PORT 8123)
URL="http://localhost:$CH_PORT/"

q() { curl -sS --fail-with-body --data-binary "$1" "$URL"; }
q "SELECT 1" >/dev/null 2>&1 || fail "ClickHouse HTTP not answering on $URL"

START=$(date +%s)
ROLLUPS="1m 5m 1h"
REPLICAS="clickhouse-01 clickhouse-02"

# ---------------------------------------------------------------- (a) schema
DIMS="time_received sampling_rate flow_type exporter_address exporter_name exporter_site exporter_role
in_if_index out_if_index in_if_name in_if_description in_if_boundary out_if_name out_if_description
out_if_boundary in_if_speed out_if_speed src_as dst_as src_country dst_country src_net_name
src_net_site src_net_role src_net_tenant dst_net_name dst_net_site dst_net_role dst_net_tenant
ip_version proto tcp_flags ip_tos forwarding_status"
dims_sql=$(echo $DIMS | sed "s/\([a-z_]*\)/'\1'/g; s/ /,/g")

# Expected columns in table order: the dimensions with the types they have in flows, then the measures.
want_cols=$(q "SELECT arrayStringConcat(groupArray(name || ':' || type), ' ') FROM
               (SELECT name, type FROM system.columns
                WHERE database = 'sanzu' AND table = 'flows_local' AND name IN ($dims_sql)
                ORDER BY position)")
want_cols="$want_cols bytes:UInt64 packets:UInt64 flow_count:UInt64"
[ "$(echo "$want_cols" | wc -w)" -eq 37 ] || fail "could not read flows_local columns: '$want_cols'"
# Then the enricher outputs tagged `rollup` (generated migrations 03xx append them after the measures),
# in manifest order, which is the order the generator adds them in.
enr_cols=$(python3 -c '
import json, sys
m = json.load(open(sys.argv[1]))
print(" ".join(c["name"] + ":" + c["type"] for e in m["enrichers"] for c in e["columns"] if c.get("rollup")))
' "$ROOT/enrichers/manifest.json") || fail "could not read rollup columns from enrichers/manifest.json"
[ -z "$enr_cols" ] || want_cols="$want_cols $enr_cols"

for R in $ROLLUPS; do
    case $R in
        1m) part="toYYYYMMDD(time_received)"; ttl=7 ;;
        5m) part="toYYYYMMDD(time_received)"; ttl=90 ;;
        1h) part="toYYYYMM(time_received)"; ttl=365 ;;
    esac
    for h in $REPLICAS; do
        got=$(q "SELECT engine, partition_key, startsWith(sorting_key,
                   'time_received, exporter_address, in_if_index, out_if_index, '),
                   position(engine_full, 'TTL time_received + toIntervalDay($ttl) ') > 0,
                   position(engine_full, 'ttl_only_drop_parts = 1') > 0,
                   position(engine_full, '(bytes, packets, flow_count)') > 0
                 FROM clusterAllReplicas(sanzu, system.tables)
                 WHERE hostName() = '$h' AND database = 'sanzu' AND name = 'flows_${R}_local'
                 FORMAT TSV")
        want=$(printf 'ReplicatedSummingMergeTree\t%s\t1\t1\t1\t1' "$part")
        [ "$got" = "$want" ] || fail "$h flows_${R}_local engine/partition/order/TTL: got '$got', want '$want'"

        got=$(q "SELECT arrayStringConcat(groupArray(name || ':' || type), ' ') FROM
                 (SELECT name, type FROM clusterAllReplicas(sanzu, system.columns)
                  WHERE hostName() = '$h' AND database = 'sanzu' AND table = 'flows_${R}_local'
                  ORDER BY position)")
        [ "$got" = "$want_cols" ] || fail "$h flows_${R}_local columns: got '$got', want '$want_cols'"

        got=$(q "SELECT engine_full FROM clusterAllReplicas(sanzu, system.tables)
                 WHERE hostName() = '$h' AND database = 'sanzu' AND name = 'flows_$R' FORMAT TSVRaw")
        # '{cluster}' is stored as written; installs older than the macro keep 'sanzu'.
        [ "$got" = "Distributed('{cluster}', 'sanzu', 'flows_${R}_local', rand())" ] \
            || [ "$got" = "Distributed('sanzu', 'sanzu', 'flows_${R}_local', rand())" ] \
            || fail "$h flows_$R: got engine '$got'"

        got=$(q "SELECT engine,
                   position(create_table_query, 'TO sanzu.flows_${R}_local') > 0,
                   position(create_table_query, 'FROM sanzu.flows_local') > 0
                 FROM clusterAllReplicas(sanzu, system.tables)
                 WHERE hostName() = '$h' AND database = 'sanzu' AND name = 'flows_${R}_mv' FORMAT TSV")
        [ "$got" = "$(printf 'MaterializedView\t1\t1')" ] \
            || fail "$h flows_${R}_mv missing or not flows_local -> flows_${R}_local: '$got'"
    done
done

# ------------------------------------------------------------- (b) synthetic
marker="TEST-$(date +%s)-$$"
TABLES="flows_local flows_1m_local flows_5m_local flows_1h_local"
checked=0
# Remove the synthetic and injected rows (best effort; the stack is disposable anyway), then let
# the reconciliation see the cleaned state.
cleanup() {
    for t in $TABLES; do
        q "ALTER TABLE sanzu.$t DELETE WHERE startsWith(flow_type, '$marker') SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true
    done
    # the sketches have no flow_type; 192.0.2.9 is this test's exporter only
    for t in flows_distinct_5m_local flows_distinct_1h_local; do
        q "ALTER TABLE sanzu.$t DELETE WHERE exporter_address = toIPv6('::ffff:192.0.2.9') SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true
    done
    [ "$checked" = 0 ] || (check_now) >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 1' INT TERM
# Two consecutive whole hours ending at the current hour (inside every TTL).
H0=$(( ($(date +%s) / 3600 - 2) * 3600 ))
H1=$(( H0 + 3600 ))
row() { # row TIME SAMPLING BYTES PACKETS
    printf '{"time_received":%s,"time_flow_start":%s,"time_flow_end":%s,"sampling_rate":%s,"flow_type":"%s","exporter_address":"::ffff:192.0.2.9","in_if_index":7,"out_if_index":8,"src_addr":"::ffff:198.51.100.%s","dst_addr":"::ffff:10.0.0.1","src_port":%s,"dst_port":443,"ip_version":4,"proto":6,"bytes":%s,"packets":%s}\n' \
        "$1" "$(( $1 - 5 ))" "$1" "$2" "$marker" "$(( $3 % 250 ))" "$(( 1000 + $4 ))" "$3" "$4"
}
# minute H0+1m: three rows (two sampling 0 summed together, one sampling 1000);
# H0+7m: second 5-minute bucket; H1+30s: second hour. Addresses/ports differ per row on purpose.
data=$(
    row $((H0 + 65))  0    100 1
    row $((H0 + 80))  0    200 2
    row $((H0 + 100)) 1000 300 3
    row $((H0 + 420)) 0    400 4
    row $((H1 + 30))  512  500 5
)
printf 'INSERT INTO sanzu.flows FORMAT JSONEachRow\n%s\n' "$data" \
    | curl -sS --fail-with-body --data-binary @- "$URL?distributed_foreground_insert=1" >/dev/null \
    || fail "insert into sanzu.flows failed"

# Expected "bucket_unix sampling_rate bytes packets flow_count" lines per rollup.
exp_1m="$((H0 + 60)) 0 300 3 2
$((H0 + 60)) 1000 300 3 1
$((H0 + 420)) 0 400 4 1
$H1 512 500 5 1"
exp_5m="$H0 0 300 3 2
$H0 1000 300 3 1
$((H0 + 300)) 0 400 4 1
$H1 512 500 5 1"
exp_1h="$H0 0 700 7 3
$H0 1000 300 3 1
$H1 512 500 5 1"

agg="SELECT toUnixTimestamp(time_received), sampling_rate, sum(bytes), sum(packets), sum(flow_count)"
tail_sql="WHERE flow_type = '$marker' GROUP BY 1, 2 ORDER BY 1, 2 FORMAT TSV"

for R in $ROLLUPS; do
    eval "want=\$exp_$R"
    # Wait for replication of the rollup part, then check each replica and the Distributed table.
    for h in $REPLICAS; do
        i=0
        while :; do
            got=$(q "$agg FROM clusterAllReplicas(sanzu, sanzu.flows_${R}_local)
                     WHERE hostName() = '$h' AND flow_type = '$marker'
                     GROUP BY 1, 2 ORDER BY 1, 2 FORMAT TSV" | tr '\t' ' ')
            [ "$got" = "$want" ] && break
            i=$((i + 1))
            [ $i -lt "$SYNC_TIMEOUT" ] || fail "$h flows_${R}_local sums for $marker:
got:
$got
want:
$want"
            sleep 1
        done
    done
    got=$(q "$agg FROM sanzu.flows_$R $tail_sql" | tr '\t' ' ')
    [ "$got" = "$want" ] || fail "flows_$R (Distributed) sums for $marker:
got:
$got
want:
$want"
done

# Same totals as the raw table, which reads unaggregated rows.
got=$(q "SELECT sum(bytes), sum(packets), count() FROM sanzu.flows WHERE flow_type = '$marker' FORMAT TSV")
[ "$got" = "$(printf '1500\t15\t5')" ] || fail "sanzu.flows totals for $marker: '$got'"

# ------------------------------------------------------------------ (c) live
for t in flows flows_1m flows_5m flows_1h; do
    while :; do
        n=$(q "SELECT count() FROM sanzu.$t WHERE flow_type NOT LIKE 'TEST-%'")
        [ "$n" -gt 0 ] && break
        [ $(( $(date +%s) - START )) -lt "$LIVE_TIMEOUT" ] \
            || fail "no generator rows in sanzu.$t after ${LIVE_TIMEOUT}s"
        sleep 2
    done
done

# -------------------------------------------------------- (d) reconciliation
compose() {
    if [ -f "$ENV_FILE" ]; then docker compose --env-file "$ENV_FILE" -f "$ROOT/deploy/docker/compose.yaml" "$@"
    else docker compose -f "$ROOT/deploy/docker/compose.yaml" "$@"; fi
}
chx() { # chx REPLICA [clickhouse-client args...]
    _h=$1; shift
    compose exec -T "$_h" clickhouse-client "$@" </dev/null
}
check_now() { # run one reconciliation on each replica, after it has caught up
    for _r in $REPLICAS; do
        for _t in $TABLES; do chx "$_r" -q "SYSTEM SYNC REPLICA sanzu.$_t"; done
        _before=$(chx "$_r" -q "SELECT toUnixTimestamp64Milli(max(check_time)) FROM sanzu.rollup_reconcile")
        chx "$_r" -q "SYSTEM REFRESH VIEW sanzu.rollup_reconcile_mv"
        _i=0
        until [ "$(chx "$_r" -q "SELECT toUnixTimestamp64Milli(max(check_time)) > $_before FROM sanzu.rollup_reconcile")" = 1 ]; do
            _i=$((_i + 1))
            [ $_i -lt "$SYNC_TIMEOUT" ] || fail "$_r: no new check after SYSTEM REFRESH VIEW: $(chx "$_r" -q "SELECT status, exception FROM system.view_refreshes WHERE view = 'rollup_reconcile_mv'")"
            sleep 1
        done
    done
}
expect_diff() { # expect_diff HOUR_UNIX ROLLUP "flows bytes packets" (raw - rollup, newest check)
    for _r in $REPLICAS; do
        _got=$(chx "$_r" -q "SELECT raw_flows - rollup_flows, raw_bytes - rollup_bytes, raw_packets - rollup_packets
            FROM sanzu.rollup_reconcile WHERE hour = toDateTime($1) AND \`rollup\` = '$2'
            ORDER BY check_time DESC LIMIT 1 FORMAT TSV" | tr '\t' ' ')
        [ "$_got" = "$3" ] || fail "$_r rollup_reconcile hour $1 $2: raw - rollup is '$_got', want '$3'"
    done
}
# The Prometheus scrape query itself, run as sanzu_metrics on each replica.
SCRAPE_SQL=$(python3 - "$ROOT/prometheus/prometheus.yaml" <<'PY'
import sys
lines = open(sys.argv[1]).read().splitlines()
i = next(n for n, l in enumerate(lines) if l.strip() == "- job_name: clickhouse-rollup-reconcile")
i = next(n for n in range(i, len(lines)) if lines[n].strip() == "- >-")
ind = len(lines[i + 1]) - len(lines[i + 1].lstrip())
out = []
for l in lines[i + 1:]:
    if l.strip() and len(l) - len(l.lstrip()) < ind:
        break
    out.append(l.strip())
print(" ".join(x for x in out if x))
PY
)
expect_scrape() { # expect_scrape N1m N5m N1h (mismatched hours, per replica)
    for _r in $REPLICAS; do
        _out=$(chx "$_r" --user sanzu_metrics --password sanzu_metrics -q "$SCRAPE_SQL" 2>&1) \
            || fail "$_r: reconcile scrape query as sanzu_metrics failed: $_out"
        _got=""
        for _R in $ROLLUPS; do
            _got="$_got $(echo "$_out" | sed -n "s/^sanzu_rollup_mismatch_hours{.*rollup=\"$_R\".*} //p")"
        done
        [ "$_got" = " $1 $2 $3" ] || fail "$_r: mismatched hours (1m 5m 1h) are '$_got', want ' $1 $2 $3'"
    done
}
PROM="http://localhost:$(envget PROMETHEUS_PORT 9090)/api/v1/query"
expect_prom() { # expect_prom N1m N5m N1h: wait for the series on both replicas, and the alerts (the sketches'
    # series, distinct_*, are checked by tests/distinct_sketch.py)
    _want=""
    _alerts=""
    for _r in $REPLICAS; do
        _want="$_want$_r/1h=$3 $_r/1m=$1 $_r/5m=$2 "
        [ "$3" = 0 ] || _alerts="$_alerts$_r/1h "
        [ "$1" = 0 ] || _alerts="$_alerts$_r/1m "
        [ "$2" = 0 ] || _alerts="$_alerts$_r/5m "
    done
    _t0=$(date +%s)
    while :; do
        _got=$(curl -sS "$PROM" --data-urlencode 'query=sanzu_rollup_mismatch_hours{rollup!~"distinct_.*"}' | python3 -c '
import json, sys
r = json.load(sys.stdin)["data"]["result"]
print("".join(sorted("%s/%s=%s " % (x["metric"]["replica"], x["metric"]["rollup"], x["value"][1]) for x in r)), end="")')
        _gota=$(curl -sS "$PROM" --data-urlencode 'query=ALERTS{alertname="SanzuRollupMismatch",alertstate=~"pending|firing",rollup!~"distinct_.*"}' | python3 -c '
import json, sys
r = json.load(sys.stdin)["data"]["result"]
print("".join(sorted("%s/%s " % (x["metric"]["replica"], x["metric"]["rollup"]) for x in r)), end="")')
        [ "$_got" = "$_want" ] && [ "$_gota" = "$_alerts" ] && return 0
        [ $(( $(date +%s) - _t0 )) -lt "$PROM_TIMEOUT" ] || fail "Prometheus after ${PROM_TIMEOUT}s:
series: '$_got' want '$_want'
SanzuRollupMismatch pending/firing: '$_gota' want '$_alerts'"
        sleep 5
    done
}
# The rebuild SQL exactly as documented, for rollup $1 and the hour starting at unix time $2.
ROLLUPS_DOC="${ROLLUPS_DOC:-$ROOT/docs/rollups.md}"   # override only to show the check failing on a doctored copy
REBUILD=$(awk '/<!-- rebuild-sql/{f=1; next} f && /^```sql/{g=1; next} g && /^```/{exit} g' "$ROLLUPS_DOC")
[ -n "$REBUILD" ] || fail "no rebuild-sql block in $ROLLUPS_DOC"
# The documented INSERT has no column list, so its SELECT must produce exactly the columns of each
# rollup, in order. DESCRIBE the SELECT and compare with system.columns, so the doc cannot drift
# from the schema (a migration or `sanzu-enrich gen` that adds a rollup column fails this until the
# block is updated). Names and order are compared, types are not.
for _r in 1m 5m 1h; do
    _sel=$(printf '%s\n' "$REBUILD" | sed "s/flows_1m_local/flows_${_r}_local/g" | sed -n '/^INSERT INTO/,/;/p' | sed '1d; s/;[[:space:]]*$//')
    [ -n "$_sel" ] || fail "no INSERT ... SELECT in the rebuild block of $ROLLUPS_DOC"
    _from=$(q "SELECT toDateTime(0)")
    _doc=$(printf 'DESCRIBE TABLE (\n%s\n) FORMAT TSV\n' "$_sel" | compose exec -T clickhouse-01 clickhouse-client \
        --param_from="$_from" --param_to="$_from" 2>&1) || fail "cannot DESCRIBE the rebuild SELECT for flows_${_r}_local: $_doc"
    _doc=$(printf '%s\n' "$_doc" | cut -f1 | tr '\n' ' ')
    _tab=$(q "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.columns WHERE database = 'sanzu' AND table = 'flows_${_r}_local' ORDER BY position)")
    _tab="$_tab "
    [ "$_doc" = "$_tab" ] || fail "rebuild SQL in $ROLLUPS_DOC selects different columns than flows_${_r}_local.
  block : $_doc
  table : $_tab"
done
rebuild() { # rebuild ROLLUP HOUR_UNIX [insert-only]
    case $1 in 1m) _fn=toStartOfMinute ;; 5m) _fn=toStartOfFiveMinute ;; 1h) _fn=toStartOfHour ;; esac
    _sql=$(printf '%s\n' "$REBUILD" | sed "s/flows_1m_local/flows_$1_local/g; s/toStartOfMinute/$_fn/g")
    [ "${3:-}" != insert-only ] || _sql=$(printf '%s\n' "$_sql" | sed '/^ALTER TABLE/,/;/d')
    _from=$(q "SELECT toDateTime($2)")
    _to=$(q "SELECT toDateTime($2 + 3600)")
    printf '%s\n' "$_sql" | compose exec -T clickhouse-01 clickhouse-client \
        --param_from="$_from" --param_to="$_to" --multiquery || fail "documented rebuild SQL failed for flows_$1"
}

HPREV=$(( H0 - 3600 ))        # a checked hour in which this test stored no raw rows
HOLD=$(( H0 - 100 * 3600 ))   # older than the rotation: checked only while it differs

# The hours the deployed view visits, at every quarter hour (its schedule) of a simulated week:
# each hour must be checked at all four runs 48 to 49 hours after it ends, when Kafka's 48 h
# retention has passed for it, so that late data cannot drift unseen. The hour list is cut out
# of the view's own definition, with now() replaced and the differing-hours slots emptied.
SIM0=$(( $(date +%s) / 3600 * 3600 ))
chx clickhouse-01 -q "SELECT as_select FROM system.tables WHERE database = 'sanzu' AND name = 'rollup_reconcile_mv' FORMAT TSVRaw" \
    | python3 -c '
import sys
q, t0 = sys.stdin.read(), int(sys.argv[1])
i = q.index("(", q.index("WITH"))
depth = 0
for j in range(i, len(q)):
    depth += {"(": 1, ")": -1}.get(q[j], 0)
    if depth == 0:
        break
e = " ".join(q[i:j + 1].split())
assert q[j + 1:].lstrip().startswith("AS hours"), "WITH (...) AS hours not found in the view"
assert e.count("LIMIT 12") == 1 and e.count("now()") >= 3, "unexpected hour list: " + e
e = e.replace("LIMIT 12", "LIMIT 0")
for t in range(t0, t0 + 7 * 86400, 900):
    print("SELECT %d, arrayStringConcat(arrayMap(h -> toString(toUnixTimestamp(h)), %s), \x27,\x27) FORMAT TSV;"
          % (t, e.replace("now()", "toDateTime(%d)" % t)))
' "$SIM0" \
    | compose exec -T clickhouse-01 clickhouse-client --multiquery \
    | python3 -c '
import sys
t0 = int(sys.argv[1])
ages = {}
runs = 0
for line in sys.stdin:
    t, hours = line.split()
    runs += 1
    for h in map(int, hours.split(",")):
        ages.setdefault(h, set()).add(int(t) - (h + 3600))   # seconds after the hour ended
if runs != 7 * 96:
    sys.exit("simulated %d runs, want %d" % (runs, 7 * 96))
# hours that end inside the simulated week and have their whole 49 h inside it
hours = range(t0, t0 + 7 * 86400 - 51 * 3600, 3600)
bad = [h for h in hours if len([a for a in ages.get(h, ()) if 48 * 3600 < a <= 49 * 3600]) != 4]
if bad:
    last = [max(ages.get(h, [0])) / 3600 for h in bad]
    sys.exit("%d of %d hours are not checked at 4 runs 48-49 h after they end; "
             "their last check is %.2f to %.2f h after" % (len(bad), len(hours), min(last), max(last)))
' "$SIM0" || fail "rollup_reconcile_mv does not revisit every hour after 48 h"

# No drift: whatever the stack holds reconciles, and the newest check saw the synthetic hour.
check_now
checked=1
for h in $REPLICAS; do
    got=$(chx "$h" -q "SELECT count() >= 12, countIf(differs), sumIf(raw_flows, hour = toDateTime($H0) AND \`rollup\` = '1m') >= 4
        FROM sanzu.rollup_reconcile WHERE check_time = (SELECT max(check_time) FROM sanzu.rollup_reconcile) FORMAT TSV")
    [ "$got" = "$(printf '1\t0\t1')" ] || fail "$h without injected drift (rows>=12, differing, synthetic hour seen) = '$got':
$(chx "$h" -q "SELECT * FROM sanzu.rollup_reconcile WHERE differs ORDER BY check_time DESC LIMIT 20")"
done
expect_scrape 0 0 0

# HLATE: the hour 48 hours before the last closed one, never seen differing: late data that
# drifted after the rotation passed it. The view's hours move at 10 past: do not straddle that.
while s=$(( $(date +%s) % 3600 )); [ "$s" -ge 420 ] && [ "$s" -lt 605 ]; do sleep 5; done
HLATE=$(( ($(date +%s) - 600) / 3600 * 3600 - 3600 - 48 * 3600 ))

# Inject drift.
q "ALTER TABLE sanzu.flows_1m_local DELETE WHERE flow_type = '$marker' AND time_received < toDateTime($H1) SETTINGS mutations_sync = 2" >/dev/null
q "INSERT INTO sanzu.flows_5m_local (time_received, flow_type, bytes) VALUES (toDateTime($H0), '$marker-DRIFT', 5)" >/dev/null
q "INSERT INTO sanzu.flows_1h_local (time_received, flow_type, bytes, packets, flow_count)
   VALUES (toDateTime($HPREV), '$marker-DRIFT', 777, 7, 7), (toDateTime($HOLD), '$marker-DRIFT', 777, 7, 7),
          (toDateTime($HLATE), '$marker-DRIFT', 48, 1, 1)" >/dev/null
# The old hour is only looked at because an earlier check found it differing: record such a check.
for h in $REPLICAS; do
    chx "$h" -q "INSERT INTO sanzu.rollup_reconcile (check_time, replica, hour, \`rollup\`, raw_flows) VALUES (now64(3), hostName(), toDateTime($HOLD), '1h', 1)"
done
prev_raw=$(q "SELECT -toInt64(count()) FROM sanzu.flows_local WHERE time_received >= toDateTime($HPREV) AND time_received < toDateTime($H0)")

check_now
expect_diff "$H0" 1m "4 1000 10"
expect_diff "$H0" 5m "0 -5 0"
expect_diff "$H0" 1h "0 0 0"
expect_diff "$HPREV" 1h "-7 -777 -7"
expect_diff "$HOLD" 1h "-7 -777 -7"
expect_diff "$HLATE" 1h "-1 -48 -1"
[ "$prev_raw" != 0 ] || [ "$(q "SELECT raw_flows, rollup_flows FROM sanzu.rollup_reconcile WHERE hour = toDateTime($HPREV) AND \`rollup\` = '1h' ORDER BY check_time DESC LIMIT 1 FORMAT TSV")" = "$(printf '0\t7')" ] \
    || fail "hour present only in flows_1h not recorded as raw 0, rollup 7"
expect_scrape 0 0 0           # one check is not a mismatch
check_now
expect_scrape 1 1 3
expect_prom 1 1 3

# Repair with the documented SQL: everything clears.
rebuild 1m "$H0"
rebuild 5m "$H0"
rebuild 1h "$HPREV"
rebuild 1h "$HOLD"
rebuild 1h "$HLATE"
check_now
for R in $ROLLUPS; do expect_diff "$H0" "$R" "0 0 0"; done
expect_diff "$HPREV" 1h "0 0 0"
expect_diff "$HOLD" 1h "0 0 0"
expect_diff "$HLATE" 1h "0 0 0"
expect_scrape 0 0 0

# The test's rows of flows_1h moved to another exporter: the totals agree, two exporters differ (0219).
q "INSERT INTO sanzu.flows_1h_local SELECT * REPLACE (toIPv6('::ffff:192.0.2.10') AS exporter_address)
   FROM sanzu.flows_1h_local WHERE flow_type = '$marker' AND time_received = toDateTime($H0)" >/dev/null
q "ALTER TABLE sanzu.flows_1h_local DELETE WHERE flow_type = '$marker' AND exporter_address = toIPv6('::ffff:192.0.2.9')
   AND time_received = toDateTime($H0) SETTINGS mutations_sync = 2" >/dev/null
check_now
expect_diff "$H0" 1h "0 0 0"
for h in $REPLICAS; do
    got=$(chx "$h" -q "SELECT differing_exporters, differs FROM sanzu.rollup_reconcile WHERE hour = toDateTime($H0) AND \`rollup\` = '1h' ORDER BY check_time DESC LIMIT 1 FORMAT TSV")
    [ "$got" = "$(printf '2\t1')" ] || fail "$h: rows moved between exporters: (differing_exporters, differs) is '$got', want 2 1"
done
check_now
expect_scrape 0 0 1
rebuild 1h "$H0"
check_now
expect_scrape 0 0 0

# The INSERT without the DELETE counts the hour twice, and is caught.
twice=$(q "SELECT -toInt64(count()), -toInt64(sum(bytes)), -toInt64(sum(packets)) FROM sanzu.flows_local
    WHERE time_received >= toDateTime($H0) AND time_received < toDateTime($H1) FORMAT TSV" | tr '\t' ' ')
rebuild 1m "$H0" insert-only
check_now
expect_diff "$H0" 1m "$twice"
check_now
expect_scrape 1 0 0
rebuild 1m "$H0"
check_now
expect_diff "$H0" 1m "0 0 0"
expect_scrape 0 0 0
expect_prom 0 0 0

exit 0
