#!/bin/sh
# Rollup tables test (run after `make up`). Quiet on success; non-zero with a reason on failure.
#  (a) schema: flows_{1m,5m,1h}_local are ReplicatedSummingMergeTree with the agreed partition,
#      TTL, sort key prefix and columns (no addresses/ports) on both replicas; the Distributed
#      tables and the MVs (flows_local -> flows_R_local) exist on both replicas.
#  (b) synthetic: rows with a unique flow_type marker inserted into sanzu.flows at chosen times
#      give exact per-bucket sums in each rollup, read from the Distributed table and from each
#      replica's _local table.
#  (c) live: generator rows (not the marker) reach flows and all three rollups within LIVE_TIMEOUT.
# Env overrides: ENV_FILE (./.env), LIVE_TIMEOUT seconds (90), SYNC_TIMEOUT seconds (30).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
LIVE_TIMEOUT="${LIVE_TIMEOUT:-90}"
SYNC_TIMEOUT="${SYNC_TIMEOUT:-30}"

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

# Remove the synthetic rows (best effort; the stack is disposable anyway).
for t in flows_local flows_1m_local flows_5m_local flows_1h_local; do
    q "ALTER TABLE sanzu.$t DELETE WHERE flow_type = '$marker'" >/dev/null 2>&1 || true
done
exit 0
