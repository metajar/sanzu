#!/bin/sh
# Migration 0220: copies of one record on two shards (one throwaway container, no stack needed).
# Three ClickHouse servers in one container (2 GB), from the shipped migrations, users and storage policy:
# ch1 = shard 1 (with an embedded Keeper), ch2 and ch3 = the two replicas of shard 2.
#  (a) upgrade: a cluster at 0204 and later, without 0220, that already holds the rows; then 0220; then 0220 again.
#  (b) the rows of TestPanelBShardAddedBeforeRedelivery: offsets 0..9 on shard 1, stored when it was the only
#      shard, and the 5 that belong to shard 2 of two stored there again. 0204 says 0 on every server, 0220 says 5 on shard 1.
#  (c) the scrape query as sanzu_metrics: 5 from shard 1, no cross-shard series from shard 2 ("not compared").
#  (d) shard 2 does not answer: the refresh fails and records nothing (no false 0); the age metric grows.
#  (e) SLOW=1 only (6 min): both replicas of shard 2 more than 300 s behind: the refresh fails; one of them: the other is read.
#  (f) one shard: 0, and the view reads no raw rows.
# `live`: the same rows on the running stack of deploy/docker/compose.2shard.yaml (2 x 2, started by the caller):
# both replicas of shard 1 count 5 in the planted hour, shard 2 reports nothing, Prometheus shows 5 more than before
# and the alert is pending or firing; the rows are removed again, also on failure, and the hour reads 0. Other
# duplicates on the stack do not matter. Env: ENV_FILE (./.env), PROM_TIMEOUT (240).
# Quiet on success; non-zero with a reason on failure. KEEP=1 leaves the container for a look (not with live).
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
IMAGE=$(sed -n 's/^ *image: \(clickhouse\/clickhouse-server:[^ ]*\)$/\1/p' "$ROOT/deploy/docker/clickhouse.yaml" | head -n 1)
NAME="sanzu-cross-shard-$$"
fail() { echo "provenance_cross_shard: FAIL: $*" >&2; exit 1; }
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

# the hours move at 10 past: not during the test (about 1 minute, 7 with SLOW or live)
not_at_10_past() { if [ "$1" -ge 1 ] && [ "$1" -lt 10 ]; then sleep $(((10 - $1) * 60 + 5)); fi; }

if [ "${1:-}" = live ]; then
    ENV_FILE="${ENV_FILE:-$ROOT/.env}"; PROM_TIMEOUT="${PROM_TIMEOUT:-240}"
    chl() { _h=$1; shift
        set -- -f "$ROOT/deploy/docker/compose.yaml" -f "$ROOT/deploy/docker/compose.2shard.yaml" exec -T "$_h" clickhouse-client "$@"
        [ ! -f "$ENV_FILE" ] || set -- --env-file "$ENV_FILE" "$@"
        docker compose "$@" </dev/null; }
    ALL="clickhouse-01 clickhouse-02 clickhouse-03 clickhouse-04"
    PART=7772   # no real partition has this number
    [ "$(chl clickhouse-01 -q "SELECT uniqExact(shard_num) FROM system.clusters WHERE cluster = 'sanzu'")" = 2 ] || fail "not a stack of two shards (compose.2shard.yaml)"
    not_at_10_past "$(chl clickhouse-01 -q "SELECT toMinute(now())")"
    HOUR=$(chl clickhouse-01 -q "SELECT toUnixTimestamp(toStartOfHour(now() - INTERVAL 10 MINUTE) - INTERVAL 49 HOUR)")
    unplant() { for _t in flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local; do for _h in clickhouse-01 clickhouse-03; do
        chl $_h -q "ALTER TABLE sanzu.$_t DELETE WHERE exporter_address = toIPv6('::ffff:198.18.77.72') SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true; done; done; }
    trap unplant EXIT; trap 'exit 1' INT TERM
    plantl() { chl "$1" -q "INSERT INTO sanzu.flows_local (time_received, exporter_address, kafka_partition, kafka_offset)
        SELECT $((HOUR + 600)), toIPv6('::ffff:198.18.77.72'), $PART, number FROM numbers(10) $2"; }
    scrapel() { chl "$1" --user sanzu_metrics --password sanzu_metrics -q "$SCRAPE_SQL" | sed -n "s/^$2{.*} //p"; }
    check() { # check WANT: refresh everywhere; the planted hour: shard 1 counts WANT, 0204 counts 0, shard 2 does not compare
        for _h in clickhouse-02 clickhouse-04; do chl $_h -q "SYSTEM SYNC REPLICA sanzu.flows_local"; done
        for _h in $ALL; do
            for _v in provenance_check_mv provenance_cross_shard_mv; do
                chl $_h -q "SYSTEM REFRESH VIEW sanzu.$_v"; chl $_h -q "SYSTEM WAIT VIEW sanzu.$_v" || fail "$_h: refresh of $_v"; done
            _own=$(chl $_h -q "SELECT argMax(raw_rows - distinct_offsets, check_time) FROM sanzu.provenance_check WHERE hour = toDateTime($HOUR)")
            [ "$_own" = 0 ] || fail "$_h: the check of 0204 counts $_own in the planted hour, want 0"
            _x=$(chl $_h -q "SELECT if(count() = 0, 'none', toString(argMax(stored - distinct_offsets, check_time))) FROM sanzu.provenance_cross_shard WHERE hour = toDateTime($HOUR)")
            _want=$1; case $_h in clickhouse-03 | clickhouse-04) _want=none ;; esac
            [ "$_x" = "$_want" ] || fail "$_h: copies across shards in the planted hour '$_x', want '$_want'"
        done; }
    check 0
    base=$(scrapel clickhouse-01 sanzu_provenance_cross_shard_copies); want=$((base + 5))
    [ -z "$(scrapel clickhouse-03 sanzu_provenance_cross_shard_copies)" ] || fail "shard 2 exports a count it did not make"
    plantl clickhouse-01 ""; plantl clickhouse-03 "WHERE number % 2 = 1"
    check 5
    for _h in clickhouse-01 clickhouse-02; do
        _x=$(scrapel $_h sanzu_provenance_cross_shard_copies); [ "$_x" = "$want" ] || fail "$_h: scrape says '$_x', want $want"; done
    PORT=$(sed -n 's/^PROMETHEUS_PORT=//p' "$ENV_FILE" 2>/dev/null | tail -n 1)
    prom() { curl -sS "http://localhost:${PORT:-9090}/api/v1/query" --data-urlencode "query=$1" | python3 -c 'import json, sys; print(" ".join(x["value"][1] for x in json.load(sys.stdin)["data"]["result"]))'; }
    t0=$(date +%s)
    until [ "$(prom 'max(sanzu_provenance_cross_shard_copies)')" = "$want" ] && [ -n "$(prom 'ALERTS{alertname="SanzuProvenanceDuplicates",kind="cross_shard"}')" ]; do
        [ $(($(date +%s) - t0)) -lt "$PROM_TIMEOUT" ] || fail "Prometheus after ${PROM_TIMEOUT}s: '$(prom 'sanzu_provenance_cross_shard_copies')', alert '$(prom 'ALERTS{alertname="SanzuProvenanceDuplicates"}')'"
        sleep 5
    done
    unplant
    check 0
    exit 0
fi
WORK=$(mktemp -d)
cleanup() { [ -n "${KEEP:-}" ] && { echo "kept: container $NAME, configs $WORK" >&2; return 0; }; docker rm -f "$NAME" >/dev/null 2>&1 || true; rm -rf "$WORK"; }
trap cleanup EXIT
trap 'exit 1' INT TERM

# ---- one config directory per server
cluster() { # cluster FILE two|one
    {
        echo "<clickhouse><remote_servers replace=\"true\"><sanzu>"
        echo "<shard><internal_replication>true</internal_replication><replica><host>127.0.0.1</host><port>9101</port></replica></shard>"
        [ "$2" = one ] || echo "<shard><internal_replication>true</internal_replication><replica><host>127.0.0.1</host><port>9102</port></replica><replica><host>127.0.0.1</host><port>9103</port></replica></shard>"
        echo "</sanzu></remote_servers></clickhouse>"
    } > "$1"
}
for i in 1 2 3; do
    d="$WORK/ch$i"; mkdir -p "$d/config.d" "$d/users.d"
    shard=02; [ $i = 1 ] && shard=01
    cat > "$d/config.d/server.xml" <<XML
<clickhouse>
  <logger><level>warning</level><console>0</console><log>/data/ch$i/server.log</log><errorlog>/data/ch$i/err.log</errorlog></logger>
  <path>/data/ch$i/</path><tmp_path>/data/ch$i/tmp/</tmp_path><user_files_path>/data/ch$i/uf/</user_files_path>
  <format_schema_path>/data/ch$i/fs/</format_schema_path>
  <user_directories replace="true"><users_xml><path>users.xml</path></users_xml></user_directories>
  <tcp_port>910$i</tcp_port><http_port>820$i</http_port><interserver_http_port>930$i</interserver_http_port>
  <interserver_http_host>127.0.0.1</interserver_http_host>
  <!-- three servers in 2 GB: no system logs -->
  <query_log remove="1"/><query_thread_log remove="1"/><query_views_log remove="1"/><query_metric_log remove="1"/><part_log remove="1"/><trace_log remove="1"/><text_log remove="1"/><metric_log remove="1"/><latency_log remove="1"/><error_log remove="1"/><asynchronous_metric_log remove="1"/><processors_profile_log remove="1"/><asynchronous_insert_log remove="1"/><background_schedule_pool_log remove="1"/><opentelemetry_span_log remove="1"/><zookeeper_log remove="1"/><aggregated_zookeeper_log remove="1"/><transactions_info_log remove="1"/><crash_log remove="1"/><session_log remove="1"/><blob_storage_log remove="1"/><backup_log remove="1"/><s3queue_log remove="1"/><azure_queue_log remove="1"/><iceberg_metadata_log remove="1"/><delta_lake_metadata_log remove="1"/>
  <mysql_port remove="1"/><postgresql_port remove="1"/>
  <listen_host>127.0.0.1</listen_host>
  <max_server_memory_usage>640000000</max_server_memory_usage>
  <mark_cache_size>20000000</mark_cache_size><uncompressed_cache_size>0</uncompressed_cache_size><index_mark_cache_size>5000000</index_mark_cache_size><mmap_cache_size>0</mmap_cache_size><compiled_expression_cache_size>10000000</compiled_expression_cache_size>
  <zookeeper><node><host>127.0.0.1</host><port>9181</port></node></zookeeper>
  <distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
  <macros><cluster>sanzu</cluster><shard>$shard</shard><replica>ch$i</replica></macros>
  <storage_configuration><disks><cold><type>local</type><path>/data/ch$i-cold/</path></cold></disks>
    <policies><sanzu_tiered><volumes><default><disk>default</disk></default><cold><disk>cold</disk></cold></volumes></sanzu_tiered></policies></storage_configuration>
</clickhouse>
XML
    cp "$ROOT/clickhouse/config/server/users.d/sanzu-users.xml" "$d/users.d/"
    cluster "$d/config.d/cluster.xml" two
done
cat > "$WORK/ch1/config.d/keeper.xml" <<'XML'
<clickhouse><keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>
<log_storage_path>/data/keeper/log</log_storage_path><snapshot_storage_path>/data/keeper/snap</snapshot_storage_path>
<raft_configuration><server><id>1</id><hostname>127.0.0.1</hostname><port>9234</port></server></raft_configuration></keeper_server></clickhouse>
XML
chmod -R a+rX "$WORK"

docker run -d --name "$NAME" --memory 2g --cpus 2 --network none --entrypoint sleep \
    -v "$ROOT/clickhouse:/repo:ro" -v "$ROOT/prometheus:/prom:ro" -v "$WORK:/work" "$IMAGE" infinity >/dev/null
sh_in() { docker exec -i "$NAME" sh -euc "$1"; }
ch() { _i=$1; shift; docker exec -i "$NAME" clickhouse-client --port "910$_i" "$@" </dev/null; }
start() { # start N
    sh_in "mkdir -p /data/ch$1 /data/ch$1-cold /etc/ch$1; cp -r /etc/clickhouse-server/config.xml /etc/clickhouse-server/users.xml /etc/ch$1/
           ln -sfn /work/ch$1/config.d /etc/ch$1/config.d; ln -sfn /work/ch$1/users.d /etc/ch$1/users.d
           cd /data/ch$1; setsid clickhouse-server --config-file=/etc/ch$1/config.xml > /data/ch$1/out 2>&1 & echo \$! > /data/ch$1.pid"
}
wait_up() { _n=0; until ch "$1" -q "SELECT 1" >/dev/null 2>&1; do _n=$((_n + 1))
    [ $_n -lt 90 ] || fail "server $1 did not start: $(sh_in "tail -n 5 /data/ch$1/err.log /data/ch$1/out" 2>&1)"; sleep 1; done; }
stop() { sh_in "kill -9 \$(cat /data/ch$1.pid)"; _n=0
    while ch "$1" -q "SELECT 1" >/dev/null 2>&1; do _n=$((_n + 1)); [ $_n -lt 30 ] || fail "server $1 still answers after kill"; sleep 1; done; }
for i in 1 2 3; do start $i; done
for i in 1 2 3; do wait_up $i; done

# ---- (a) the cluster as it is before 0220, with rows
migrate() { # migrate DIR
    docker exec -e CLICKHOUSE_HOST=127.0.0.1 -e CLICKHOUSE_PORT=9101 -e MIGRATIONS_DIR="$1" "$NAME" sh /repo/migrate.sh 2>&1; }
sh_in "mkdir -p /old && cp /repo/migrations/*.sql /old/ && rm /old/0220_*"
out=$(migrate /old) || fail "migrations before 0220: $out"
not_at_10_past "$(ch 1 -q "SELECT toMinute(now())")"
HOUR=$(ch 1 -q "SELECT toUnixTimestamp(toStartOfHour(now() - INTERVAL 10 MINUTE) - INTERVAL 49 HOUR)")
plant() { # plant SERVER "WHERE ..."
    ch "$1" -q "INSERT INTO sanzu.flows_local (time_received, exporter_address, kafka_partition, kafka_offset)
                SELECT $((HOUR + 600)), toIPv6('::ffff:198.18.0.1'), 0, number FROM numbers(10) $2"; }
plant 1 ""                          # one shard: everything on it
plant 2 "WHERE number % 2 = 1"      # two shards of weight 1: ShardOf sends partition + offset odd to shard 2
ch 3 -q "SYSTEM SYNC REPLICA sanzu.flows_local"
out=$(migrate /repo/migrations) || fail "migration 0220 on a cluster with data: $out"
echo "$out" | grep -q 'done: 1 applied' || fail "the upgrade applied something else than 0220: $out"
docker exec "$NAME" sh -c "clickhouse-client --port 9101 --multiquery < /repo/migrations/0220_provenance_cross_shard.sql" >"$WORK/again" 2>&1 ||
    fail "0220 a second time: $(cat "$WORK/again")"

refresh() { # refresh SERVER VIEW: one run; 0 if it succeeded
    ch "$1" -q "SYSTEM REFRESH VIEW sanzu.$2" && ch "$1" -q "SYSTEM WAIT VIEW sanzu.$2" >"$WORK/refresh" 2>&1; }
must() { refresh "$1" "$2" || fail "server $1: refresh of $2: $(cat "$WORK/refresh")"; }
newest() { ch "$1" -q "SELECT stored, distinct_offsets, cross_shard_copies, shards FROM sanzu.provenance_cross_shard WHERE hour = toDateTime($HOUR) ORDER BY check_time DESC LIMIT 1 FORMAT TSV" | tr '\t' ' '; }
runs() { ch "$1" -q "SELECT countIf(hour = toDateTime(0)), countIf(hour > toDateTime(0)) FROM sanzu.provenance_cross_shard FORMAT TSV" | tr '\t' ' '; }

# ---- (b) what each check says
for i in 1 2 3; do must $i provenance_check_mv; must $i provenance_cross_shard_mv; done
for i in 1 2 3; do
    got=$(ch $i -q "SELECT argMax(raw_rows - distinct_offsets, check_time) FROM sanzu.provenance_check WHERE hour = toDateTime($HOUR)")
    [ "$got" = 0 ] || fail "server $i: the check of 0204 says $got, want 0 (it cannot see other shards)"
done
got=$(newest 1); [ "$got" = "15 10 5 2" ] || fail "shard 1 (stored distinct copies shards): '$got', want '15 10 5 2'"
for i in 2 3; do
    set -- $(runs $i); { [ "$1" -ge 1 ] && [ "$2" = 0 ]; } || fail "server $i of shard 2: $1 runs and $2 compared hours recorded, want at least 1 and 0"
done

# ---- (c) the scrape
scrape() { ch "$1" --user sanzu_metrics --password sanzu_metrics -q "$SCRAPE_SQL" 2>&1 || fail "server $1: scrape query as sanzu_metrics: $(ch "$1" --user sanzu_metrics --password sanzu_metrics -q "$SCRAPE_SQL" 2>&1 | head -3)"; }
metric() { scrape "$1" | sed -n "s/^$2{.*} //p"; }
[ "$(metric 1 sanzu_provenance_cross_shard_copies)" = 5 ] || fail "scrape of shard 1: $(scrape 1)"
[ "$(metric 1 sanzu_provenance_duplicate_rows)" = 0 ] || fail "the metric of 0204 changed its meaning: $(scrape 1)"
[ -z "$(metric 2 sanzu_provenance_cross_shard_copies)" ] || fail "shard 2 reports a cross-shard count it did not make: $(scrape 2)"
for i in 1 2; do a=$(metric $i sanzu_provenance_check_age_seconds); { [ -n "$a" ] && [ "$a" -lt 600 ]; } || fail "server $i: age '$a'"; done

# ---- (d) shard 2 does not answer
before=$(runs 1)
stop 2; stop 3
if refresh 1 provenance_cross_shard_mv; then fail "a check without shard 2 succeeded: $(newest 1)"; fi
[ "$(runs 1)" = "$before" ] || fail "a check without shard 2 recorded something: $before -> $(runs 1)"
sleep 3
a=$(metric 1 sanzu_provenance_check_age_seconds); [ "$a" -ge 3 ] || fail "the age does not show the missed check: $a"

start 2; start 3; wait_up 2; wait_up 3
must 1 provenance_cross_shard_mv
[ "$(newest 1)" = "15 10 5 2" ] || fail "after shard 2 came back: $(newest 1)"

# ---- (e) replicas of shard 2 behind: each has a part the other one may not fetch
if [ -n "${SLOW:-}" ]; then
    for i in 2 3; do ch $i -q "SYSTEM STOP FETCHES sanzu.flows_local"; done
    for i in 2 3; do ch $i -q "INSERT INTO sanzu.flows_local (time_received, kafka_partition, kafka_offset) VALUES ($((HOUR + 600)), 65535, $i)"; done
    sleep 330
    if refresh 1 provenance_cross_shard_mv; then
        fail "both replicas of shard 2 behind ($(ch 2 -q "SELECT absolute_delay FROM system.replicas WHERE table = 'flows_local'") s, $(ch 3 -q "SELECT absolute_delay FROM system.replicas WHERE table = 'flows_local'") s), and the check succeeded"; fi
    ch 3 -q "SYSTEM START FETCHES sanzu.flows_local"; ch 3 -q "SYSTEM SYNC REPLICA sanzu.flows_local"
    must 1 provenance_cross_shard_mv
    [ "$(newest 1)" = "15 10 5 2" ] || fail "with one replica of shard 2 behind: $(newest 1)"
    ch 2 -q "SYSTEM START FETCHES sanzu.flows_local"; ch 2 -q "SYSTEM SYNC REPLICA sanzu.flows_local"
fi

# ---- the copies removed: the next check says 0
ch 2 -q "ALTER TABLE sanzu.flows_local DELETE WHERE kafka_partition = 0 SETTINGS mutations_sync = 2"
must 1 provenance_cross_shard_mv
[ "$(metric 1 sanzu_provenance_cross_shard_copies)" = 0 ] || fail "after the copies were removed: $(scrape 1)"

# ---- (f) one shard
cluster "$WORK/ch1/config.d/cluster.xml" one
ch 1 -q "SYSTEM RELOAD CONFIG"
must 1 provenance_cross_shard_mv
[ "$(ch 1 -q "SELECT argMax(shards, check_time) FROM sanzu.provenance_cross_shard WHERE hour = toDateTime(0)")" = 1 ] || fail "the view did not see one shard"
[ "$(metric 1 sanzu_provenance_cross_shard_copies)" = 0 ] || fail "one shard: $(scrape 1)"
got=$(ch 1 -q "SELECT read_rows FROM system.view_refreshes WHERE view = 'provenance_cross_shard_mv'")
[ "$got" -lt 10 ] || fail "one shard: the view read $got rows; raw holds $(ch 1 -q "SELECT count() FROM sanzu.flows_local")"
