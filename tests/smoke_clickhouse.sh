#!/bin/sh
# Smoke test for the ClickHouse fragment. Quiet on success; non-zero with a reason on failure.
# `smoke_clickhouse.sh settings` runs only the read-only check of sanzu_ingest's effective insert
# settings, on every replica (`make smoke` runs it against the full stack).
# Expects the stack to be up:
#   docker compose --env-file .env -f deploy/docker/clickhouse.yaml up -d --wait
# Env overrides: ENV_FILE (./.env), COMPOSE_FILE_PATH (deploy/docker/clickhouse.yaml).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
COMPOSE_FILE_PATH="${COMPOSE_FILE_PATH:-$ROOT/deploy/docker/clickhouse.yaml}"

fail() { echo "smoke_clickhouse: FAIL: $*" >&2; exit 1; }

PORT=""
[ -f "$ENV_FILE" ] && PORT=$(sed -n 's/^CLICKHOUSE_HTTP_PORT=//p' "$ENV_FILE" | tail -n 1)
PORT="${PORT:-8123}"
URL="http://localhost:$PORT/"

if [ -f "$ENV_FILE" ]; then
    compose() { docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE_PATH" "$@"; }
else
    compose() { docker compose -f "$COMPOSE_FILE_PATH" "$@"; }
fi

# chq USER:PASS SQL [stdin-data-file] -> prints body; returns non-zero on HTTP error
chq() {
    _auth="$1"; _sql="$2"
    if [ $# -ge 3 ]; then
        curl -sS --fail-with-body -u "$_auth" --data-binary "@$3" \
            "$URL?query=$(urlenc "$_sql")"
    else
        curl -sS --fail-with-body -u "$_auth" --data-binary "$_sql" "$URL"
    fi
}
urlenc() { python3 -c 'import sys,urllib.parse;print(urllib.parse.quote(sys.argv[1]))' "$1"; }
q() { chq default: "$1"; }

q "SELECT 1" >/dev/null 2>&1 || fail "ClickHouse HTTP not answering on $URL"

# 0. Connect's insert semantics are the repo's, not the server defaults (effective values of
#    profile sanzu_ingest, clickhouse/config/server/users.d/sanzu-users.xml).
settings="distributed_foreground_insert=true async_insert=false wait_for_async_insert=true
deduplicate_insert=enable insert_deduplicate=true async_insert_deduplicate=true
deduplicate_blocks_in_dependent_materialized_views=true input_format_skip_unknown_fields=false"
for s in $settings; do
    name=${s%=*}
    got=$(chq sanzu_ingest: "SELECT toString(getSetting('$name'))") ||
        fail "cannot read setting $name as sanzu_ingest: $got"
    [ "$got" = "${s#*=}" ] || fail "sanzu_ingest effective $name = '$got', want '${s#*=}'"
    # a value equal to the server default would pass above without being pinned
    got=$(q "SELECT count() FROM clusterAllReplicas(sanzu, system.settings_profile_elements)
             WHERE profile_name = 'sanzu_ingest' AND setting_name = '$name'") ||
        fail "cannot read system.settings_profile_elements"
    [ "$got" = 2 ] || fail "$name is not set in profile sanzu_ingest on both replicas (found on $got)"
done

# 0b. The exactly-once sink (sanzu_clickhouse) runs as sanzu_ingest and reads clusterAllReplicas and
#     system tables (clusters, macros, replicas, parts, merge_tree_settings, replication_queue,
#     zookeeper need a grant; the sink only warns without merge_tree_settings; one, settings, tables need none) to find rows already stored. Code 497 "READ ON REMOTE" without the grants
#     (clickhouse/config/server/users.d/sanzu-users.xml). Run it with each replica as the initiator.
ingest_sql="SELECT count() FROM clusterAllReplicas('{cluster}', sanzu.flows_local) WHERE 0;
SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster');
SELECT count() FROM clusterAllReplicas('{cluster}', system.replicas) WHERE 0;
SELECT count() FROM system.replicas;
SELECT count() FROM system.parts;
SELECT count() FROM system.merge_tree_settings;
SELECT count() FROM system.settings;
SELECT count() FROM system.tables;
SELECT count() FROM system.one;
SELECT count() FROM system.replication_queue;
SELECT count() FROM system.zookeeper WHERE path = '/'"
for r in clickhouse-01 clickhouse-02; do
    out=$(compose exec -T "$r" \
          clickhouse-client --user sanzu_ingest --multiquery --query "$ingest_sql" 2>&1) ||
        fail "sink queries as sanzu_ingest on $r: $out"
done
[ "${1:-}" != settings ] || exit 0

# 1. Tables exist on both replicas.
got=$(q "SELECT hostName(), name FROM clusterAllReplicas(sanzu, system.tables)
         WHERE database = 'sanzu' AND name IN ('flows', 'flows_local')
         ORDER BY 1, 2 FORMAT CSV" | tr -d '"' | tr '\n' ' ')
want="clickhouse-01,flows clickhouse-01,flows_local clickhouse-02,flows clickhouse-02,flows_local "
[ "$got" = "$want" ] || fail "tables per replica: got '$got', want '$want'"

# 2. JSONEachRow insert into sanzu.flows shows up on both replicas' flows_local.
marker="smoke-$(date +%s)-$$"
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
now=$(date +%s)
cat > "$tmp" <<JSON
{"time_received":$now,"time_flow_start":$((now - 10)),"time_flow_end":$now,"sampling_rate":1000,"flow_type":"IPFIX","exporter_address":"::ffff:192.0.2.1","exporter_name":"$marker","in_if_index":10,"out_if_index":20,"src_addr":"::ffff:198.51.100.7","dst_addr":"2001:db8::1","src_port":443,"dst_port":51234,"ip_version":4,"proto":6,"tcp_flags":24,"bytes":1500,"packets":1,"enrich_missing":["geoip"]}
JSON
chq default: "INSERT INTO sanzu.flows FORMAT JSONEachRow" "$tmp" >/dev/null \
    || fail "JSONEachRow insert into sanzu.flows failed"

i=0
while :; do
    got=$(q "SELECT hostName(), count() FROM clusterAllReplicas(sanzu, sanzu.flows_local)
             WHERE exporter_name = '$marker' GROUP BY 1 ORDER BY 1 FORMAT CSV" | tr -d '"' | tr '\n' ' ')
    [ "$got" = "clickhouse-01,1 clickhouse-02,1 " ] && break
    i=$((i + 1))
    [ $i -lt 30 ] || fail "inserted row not on both replicas after 30s: '$got'"
    sleep 1
done

row=$(q "SELECT exporter_address, src_addr, dst_addr, src_port, bytes, src_country, enrich_missing
         FROM sanzu.flows WHERE exporter_name = '$marker' FORMAT TSV")
want=$(printf '::ffff:192.0.2.1\t::ffff:198.51.100.7\t2001:db8::1\t443\t1500\t\t['"'"'geoip'"'"']')
[ "$row" = "$want" ] || fail "row read back wrong: got '$row', want '$want'"

# 3. grafana can SELECT, cannot INSERT.
chq grafana:grafana "SELECT count() FROM sanzu.flows" >/dev/null 2>&1 \
    || fail "grafana user cannot SELECT from sanzu.flows"
if chq grafana:grafana "INSERT INTO sanzu.flows FORMAT JSONEachRow" "$tmp" >/dev/null 2>&1; then
    fail "grafana user was able to INSERT into sanzu.flows"
fi
q "SELECT count() FROM sanzu.flows WHERE exporter_name = '$marker'" | grep -qx 1 \
    || fail "row count changed after grafana INSERT attempt"

# 4. Re-running the migrator is a no-op and exits 0.
before=$(q "SELECT groupArray(version) FROM (SELECT version FROM sanzu.schema_migrations ORDER BY version)")
out=$(compose run --rm --no-deps clickhouse-migrate 2>&1) \
    || { echo "$out" >&2; fail "re-running clickhouse-migrate exited non-zero"; }
echo "$out" | grep -q "done: 0 applied" || { echo "$out" >&2; fail "migrator re-run applied something"; }
after=$(q "SELECT groupArray(version) FROM (SELECT version FROM sanzu.schema_migrations ORDER BY version)")
[ "$before" = "$after" ] || fail "schema_migrations changed on re-run: '$before' -> '$after'"
[ "$after" != "[]" ] || fail "schema_migrations is empty"

# Remove the test row from raw AND the rollups (best effort): deleting it from one side only
# would be drift that the rollup reconciliation reports.
for t in flows_local flows_1m_local flows_5m_local flows_1h_local; do
    # a mutation: the lightweight DELETE FROM is refused on flows_local (projection prov_units)
    q "ALTER TABLE sanzu.$t DELETE WHERE exporter_name = '$marker'" >/dev/null 2>&1 || true
done
for t in flows_distinct_5m_local flows_distinct_1h_local; do  # no exporter_name there
    q "ALTER TABLE sanzu.$t DELETE WHERE exporter_address = toIPv6('::ffff:192.0.2.1') AND in_if_index = 10 AND out_if_index = 20" >/dev/null 2>&1 || true
done
exit 0
