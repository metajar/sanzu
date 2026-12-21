#!/bin/sh
# Schema of exactly-once delivery on the running Docker stack (`make up` first; `make
# test-exactly-once-schema` does both). Quiet on success; non-zero with a reason on failure.
#  (a) migrations 0203 and 0215, on both replicas: column sanzu_unit on flows_local and sanzu.flows;
#      projection prov_units on flows_local is defined as in 0203/0215 and built for every active part
#      (prov_bm, its pre-release predecessor, is gone); the unit lookup of the sink is answered
#      from it (EXPLAIN names the projection); replicated_deduplication_window is 250000 and
#      replicated_deduplication_window_seconds 3600 (0216) on flows_local, the three rollup locals and
#      the two distinct-address sketches (every table a view on flows_local writes to); sanzu.flows shards by cityHash64(kafka_partition,
#      kafka_offset) and has the columns of flows_local.
#  (b) migration 0204, on both replicas: duplicates planted in raw (same kafka_partition and
#      kafka_offset, an hour of the 48 h revisit) are recorded in sanzu.provenance_check by a
#      refresh of provenance_check_mv; the Prometheus scrape query, run as sanzu_metrics, reports them;
#      Prometheus shows the series and SanzuProvenanceDuplicates pending/firing; after the rows
#      are deleted the next check reads 0 again. The rows carry an exporter address of their own
#      and are removed from raw and the rollups at the end (also when the test fails).
#  (c) migration 0220, on both replicas: provenance_cross_shard and its view exist; with the one shard of this
#      stack a refresh compares nothing, records shards = 1 and reads no raw rows, and the scrape reports 0 copies
#      although (b) planted duplicates. Two shards: tests/provenance_cross_shard.sh.
# Env overrides: ENV_FILE (./.env), SYNC_TIMEOUT seconds (60), PROM_TIMEOUT seconds (240).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
SYNC_TIMEOUT="${SYNC_TIMEOUT:-60}"
PROM_TIMEOUT="${PROM_TIMEOUT:-240}"
REPLICAS="clickhouse-01 clickhouse-02"
TABLES="flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local"

fail() { echo "exactly_once_schema: FAIL: $*" >&2; exit 1; }
envget() {
    _v=""
    [ -f "$ENV_FILE" ] && _v=$(sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1)
    echo "${_v:-$2}"
}
compose() {
    if [ -f "$ENV_FILE" ]; then docker compose --env-file "$ENV_FILE" -f "$ROOT/deploy/docker/compose.yaml" "$@"
    else docker compose -f "$ROOT/deploy/docker/compose.yaml" "$@"; fi
}
chx() { # chx REPLICA [clickhouse-client args...]
    _h=$1; shift
    compose exec -T "$_h" clickhouse-client "$@" </dev/null
}
URL="http://localhost:$(envget CLICKHOUSE_HTTP_PORT 8123)/"
q() { curl -sS --fail-with-body --data-binary "$1" "$URL"; }
q "SELECT 1" >/dev/null 2>&1 || fail "ClickHouse HTTP not answering on $URL"

# ---------------------------------------------------------------- (a) migrations 0203, 0215
for r in $REPLICAS; do
    ddl=$(chx "$r" -q "SELECT create_table_query FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local' FORMAT TSVRaw")
    # the column and the projection are part of the table definition, with the small granularity
    printf '%s' "$ddl" | tr -s ' \n' ' ' | grep -q '`sanzu_unit` UInt64 DEFAULT 0' ||
        fail "$r: flows_local has no column sanzu_unit UInt64 DEFAULT 0 (migration 0203 / 0215): $ddl"
    printf '%s' "$ddl" | tr -s ' \n' ' ' | grep -q 'PROJECTION prov_units (SELECT toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024), sanzu_unit, groupBitmapState(kafka_offset) GROUP BY toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024), sanzu_unit) WITH SETTINGS (index_granularity = 64)' ||
        fail "$r: flows_local has no projection prov_units as migrations 0203 / 0215 define it: $ddl"
    printf '%s' "$ddl" | grep -q 'PROJECTION prov_bm' && fail "$r: flows_local still has projection prov_bm (0215 drops it): $ddl"
    # built for every active part with rows (new parts get it on insert, old ones by MATERIALIZE PROJECTION)
    got=$(chx "$r" -q "SELECT (SELECT count() FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active AND rows > 0),
                              (SELECT count() FROM system.projection_parts WHERE database = 'sanzu' AND table = 'flows_local' AND name = 'prov_units' AND active) FORMAT TSV")
    set -- $got
    [ "$1" = "$2" ] || fail "$r: flows_local has $1 active parts but $2 prov_units projection parts (is the MATERIALIZE mutation still running? system.mutations; a cluster upgraded through 0215 materializes by hand)"
    # the sink's lookup (offsets and the cell's units per part) is answered from the projection
    # (a block that exists: for no data at all the planner reads nothing and needs no projection)
    blk=$(chx "$r" -q "SELECT kafka_partition, intDiv(kafka_offset, 1024), toYYYYMMDD(time_received) FROM sanzu.flows_local
                       WHERE kafka_partition != 65535 ORDER BY time_received DESC LIMIT 1 FORMAT TSV")
    [ -n "$blk" ] || fail "$r: no stored flow with provenance to look up (is the generator running?)"
    set -- $blk
    explain=$(chx "$r" -q "EXPLAIN indexes = 1 SELECT _part, sanzu_unit, groupBitmapState(kafka_offset) FROM sanzu.flows_local
        WHERE toYYYYMMDD(time_received) = $3 AND kafka_partition = $1
        GROUP BY toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024), sanzu_unit, _part FORMAT TSVRaw")
    echo "$explain" | grep -q 'prov_units' || fail "$r: the unit lookup does not read projection prov_units: $explain"
    for t in $TABLES; do
        w=$(chx "$r" -q "SELECT create_table_query FROM system.tables WHERE database = 'sanzu' AND name = '$t' FORMAT TSVRaw" |
            sed -n 's/.*replicated_deduplication_window = \([0-9]*\).*/\1/p')
        [ "$w" = 250000 ] || fail "$r: $t replicated_deduplication_window is '$w', want 250000"
        ws=$(chx "$r" -q "SELECT create_table_query FROM system.tables WHERE database = 'sanzu' AND name = '$t' FORMAT TSVRaw" |
            sed -n 's/.*replicated_deduplication_window_seconds = \([0-9]*\).*/\1/p')
        [ "$ws" = 3600 ] || fail "$r: $t replicated_deduplication_window_seconds is '$ws', want 3600 (migration 0216: raw and every rollup evict the same records)"
    done
    key=$(chx "$r" -q "SELECT create_table_query FROM system.tables WHERE database = 'sanzu' AND name = 'flows' FORMAT TSVRaw")
    printf '%s' "$key" | grep -q "ENGINE = Distributed('{cluster}', 'sanzu', 'flows_local', kafka_partition + kafka_offset)" ||
        fail "$r: sanzu.flows is not sharded by kafka_partition + kafka_offset: $key"
    same=$(chx "$r" -q "SELECT (SELECT groupArray((name, type)) FROM (SELECT name, type FROM system.columns WHERE database = 'sanzu' AND table = 'flows' ORDER BY position))
                             = (SELECT groupArray((name, type)) FROM (SELECT name, type FROM system.columns WHERE database = 'sanzu' AND table = 'flows_local' ORDER BY position))")
    [ "$same" = 1 ] || fail "$r: sanzu.flows and flows_local have different columns"
done

# ---------------------------------------------------------------- (b) migration 0204
for r in $REPLICAS; do
    n=$(chx "$r" -q "SELECT count() FROM system.tables WHERE database = 'sanzu' AND name IN ('provenance_check', 'provenance_check_mv')")
    [ "$n" = 2 ] || fail "$r: sanzu.provenance_check / provenance_check_mv missing (migration 0204)"
done
SCRAPE_SQL=$(python3 - "$ROOT/prometheus/prometheus.yaml" <<'PY'
import sys
lines = open(sys.argv[1]).read().splitlines()
i = next(n for n, l in enumerate(lines) if l.strip() == "- job_name: clickhouse-provenance")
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
[ -n "$SCRAPE_SQL" ] || fail "no clickhouse-provenance scrape query in prometheus/prometheus.yaml"

# The hour 48 h before the last closed one is always visited. Rows of an address of their own.
START=$(date +%s)
HOUR=$(q "SELECT toUnixTimestamp(toStartOfHour(now() - INTERVAL 10 MINUTE) - INTERVAL 49 HOUR)")
EXPORTER="198.18.$((START / 256 % 256)).$((START % 256))"
PART=7771   # no real partition has this number
PLANT="INSERT INTO sanzu.flows (time_received, exporter_address, kafka_partition, kafka_offset)
       SETTINGS deduplicate_insert = 'disable', async_insert = 0, distributed_foreground_insert = 1"
cleanup() {
    for t in $TABLES; do
        q "ALTER TABLE sanzu.$t DELETE WHERE exporter_address = toIPv6('::ffff:$EXPORTER') SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true
    done
}
trap cleanup EXIT
trap 'exit 1' INT TERM
q "$PLANT SELECT $((HOUR + 600)), toIPv6('::ffff:$EXPORTER'), $PART, number FROM numbers(20)"
q "$PLANT SELECT $((HOUR + 600)), toIPv6('::ffff:$EXPORTER'), $PART, number FROM numbers(3)"   # 3 offsets twice
for r in $REPLICAS; do for t in flows_local; do chx "$r" -q "SYSTEM SYNC REPLICA sanzu.$t"; done; done

refresh() { # refresh: one check on each replica, after it has caught up
    for _r in $REPLICAS; do
        _before=$(chx "$_r" -q "SELECT toUnixTimestamp64Milli(max(check_time)) FROM sanzu.provenance_check")
        chx "$_r" -q "SYSTEM REFRESH VIEW sanzu.provenance_check_mv"
        _i=0
        until [ "$(chx "$_r" -q "SELECT toUnixTimestamp64Milli(max(check_time)) > $_before FROM sanzu.provenance_check")" = 1 ]; do
            _i=$((_i + 1))
            [ $_i -lt "$SYNC_TIMEOUT" ] || fail "$_r: no new check after SYSTEM REFRESH VIEW: $(chx "$_r" -q "SELECT status, exception FROM system.view_refreshes WHERE view = 'provenance_check_mv'")"
            sleep 1
        done
    done
}
expect_check() { # expect_check "raw distinct" : the newest check of the planted hour, per replica
    for _r in $REPLICAS; do
        _got=$(chx "$_r" -q "SELECT raw_rows, distinct_offsets FROM sanzu.provenance_check WHERE hour = toDateTime($HOUR)
                             ORDER BY check_time DESC LIMIT 1 FORMAT TSV" | tr '\t' ' ')
        [ "$_got" = "$1" ] || fail "$_r provenance_check hour $HOUR (raw_rows distinct_offsets): '$_got', want '$1'"
    done
}
expect_scrape() { # expect_scrape N: the scrape query as sanzu_metrics, on each replica, counts N duplicate rows
    for _r in $REPLICAS; do
        _out=$(chx "$_r" --user sanzu_metrics --password sanzu_metrics -q "$SCRAPE_SQL" 2>&1) ||
            fail "$_r: provenance scrape query as sanzu_metrics failed: $_out"
        _got=$(echo "$_out" | sed -n "s/^sanzu_provenance_duplicate_rows{.*} //p")
        [ "$_got" = "$1" ] || fail "$_r: sanzu_provenance_duplicate_rows is '$_got', want $1: $_out"
        echo "$_out" | grep -q '^sanzu_provenance_check_age_seconds{' || fail "$_r: no sanzu_provenance_check_age_seconds: $_out"
    done
}

refresh
expect_check "23 20"
expect_scrape 3

# ---------------------------------------------------------------- (c) migration 0220, while the duplicates are there
for r in $REPLICAS; do
    n=$(chx "$r" -q "SELECT count() FROM system.tables WHERE database = 'sanzu' AND name IN ('provenance_cross_shard', 'provenance_cross_shard_mv')")
    [ "$n" = 2 ] || fail "$r: sanzu.provenance_cross_shard / provenance_cross_shard_mv missing (migration 0220)"
    chx "$r" -q "SYSTEM REFRESH VIEW sanzu.provenance_cross_shard_mv"
    chx "$r" -q "SYSTEM WAIT VIEW sanzu.provenance_cross_shard_mv" || fail "$r: the refresh of provenance_cross_shard_mv failed"
    got=$(chx "$r" -q "SELECT argMax(shards, check_time), countIf(hour > toDateTime(0)) FROM sanzu.provenance_cross_shard FORMAT TSV" | tr '\t' ' ')
    [ "$got" = "1 0" ] || fail "$r provenance_cross_shard (shards, compared hours): '$got', want '1 0'"
    # system.clusters and the one row of the run, never raw
    got=$(chx "$r" -q "SELECT read_rows FROM system.view_refreshes WHERE database = 'sanzu' AND view = 'provenance_cross_shard_mv'")
    [ "$got" -lt 100 ] || fail "$r: with one shard the check over all shards read $got rows, want none of raw"
    got=$(chx "$r" --user sanzu_metrics --password sanzu_metrics -q "$SCRAPE_SQL" | sed -n "s/^sanzu_provenance_cross_shard_copies{.*} //p")
    [ "$got" = 0 ] || fail "$r: sanzu_provenance_cross_shard_copies is '$got', want 0 with one shard"
done

PROM="http://localhost:$(envget PROMETHEUS_PORT 9090)/api/v1/query"
prom() { curl -sS "$PROM" --data-urlencode "query=$1" | python3 -c '
import json, sys
r = json.load(sys.stdin)["data"]["result"]
print(" ".join(sorted("%s=%s" % (x["metric"]["replica"], x["value"][1]) for x in r)), end="")'; }
t0=$(date +%s)
while :; do
    got=$(prom 'sanzu_provenance_duplicate_rows')
    alerts=$(prom 'ALERTS{alertname="SanzuProvenanceDuplicates",alertstate=~"pending|firing"}' 2>/dev/null || true)
    [ "$got" = "clickhouse-01=3 clickhouse-02=3" ] && [ -n "$alerts" ] && break
    [ $(( $(date +%s) - t0 )) -lt "$PROM_TIMEOUT" ] || fail "Prometheus after ${PROM_TIMEOUT}s: sanzu_provenance_duplicate_rows '$got' (want clickhouse-01=3 clickhouse-02=3), SanzuProvenanceDuplicates pending/firing: '$alerts'"
    sleep 5
done

# the planted rows go: the next check reads 0 again
cleanup
refresh
expect_check "0 0"
expect_scrape 0
t0=$(date +%s)
while :; do
    got=$(prom 'sanzu_provenance_duplicate_rows')
    [ "$got" = "clickhouse-01=0 clickhouse-02=0" ] && break
    [ $(( $(date +%s) - t0 )) -lt "$PROM_TIMEOUT" ] || fail "Prometheus after ${PROM_TIMEOUT}s: sanzu_provenance_duplicate_rows '$got', want 0 on both replicas"
    sleep 5
done
