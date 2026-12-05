#!/bin/sh
# Security checks for the Docker stack. Quiet on success; non-zero with a reason on failure.
#   tests/security_docker.sh static   no stack: every published port binds to 127.0.0.1 by
#                                     default and BIND_ADDR / FLOW_BIND_ADDR override it
#   tests/security_docker.sh live     running stack (make up): published ports on loopback,
#                                     query-text system logs have a TTL, the Prometheus user
#                                     sanzu_metrics sees system.parts but no flows and no
#                                     query_log, the Grafana user's limits cannot be raised
# Env overrides: ENV_FILE (./.env).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
COMPOSE_FILE_PATH="$ROOT/deploy/docker/compose.yaml"
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
fail() { echo "security_docker: FAIL: $*" >&2; exit 1; }

# ports_of [VAR=value ...]: "service host_ip published/protocol" per published port.
ports_of() {
    env -u BIND_ADDR -u FLOW_BIND_ADDR "$@" docker compose -f "$COMPOSE_FILE_PATH" config --format json |
        python3 -c 'import json,sys
d = json.load(sys.stdin)
for n, s in sorted(d["services"].items()):
    for p in s.get("ports", []):
        if p.get("published"):
            print(n, p.get("host_ip") or "ALL", "%s/%s" % (p["published"], p.get("protocol", "tcp")))'
}

static() {
    out=$(ports_of) || fail "docker compose config failed"
    [ -n "$out" ] || fail "no published ports found in $COMPOSE_FILE_PATH"
    bad=$(echo "$out" | awk '$2 != "127.0.0.1"')
    [ -z "$bad" ] || fail "ports not bound to 127.0.0.1 by default: $bad"
    # Overrides: BIND_ADDR for every TCP port, FLOW_BIND_ADDR for the UDP flow ingest only.
    out=$(ports_of BIND_ADDR=192.0.2.1 FLOW_BIND_ADDR=192.0.2.2)
    bad=$(echo "$out" | awk '($3 ~ /udp$/ && $2 != "192.0.2.2") || ($3 !~ /udp$/ && $2 != "192.0.2.1")')
    [ -z "$bad" ] || fail "BIND_ADDR/FLOW_BIND_ADDR not honoured: $bad"
}

live() {
    [ -f "$ENV_FILE" ] && set -- --env-file "$ENV_FILE" || set --
    pub=$(docker compose "$@" -f "$COMPOSE_FILE_PATH" ps --format json |
        python3 -c 'import json,sys
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    rows = json.loads(line)
    for r in rows if isinstance(rows, list) else [rows]:
        for p in r.get("Publishers") or []:
            if p.get("PublishedPort"):
                print(r["Service"], p["URL"], p["PublishedPort"])')
    [ -n "$pub" ] || fail "no published ports: is the stack up (make up)?"
    bad=$(echo "$pub" | awk '$2 != "127.0.0.1"')
    [ -z "$bad" ] || fail "published on a non-loopback address: $bad"

    port=$( [ -f "$ENV_FILE" ] && sed -n 's/^CLICKHOUSE_HTTP_PORT=//p' "$ENV_FILE" | tail -n 1 || true)
    url="http://127.0.0.1:${port:-8123}/"
    q() { curl -sS --fail-with-body -u "$1" --data-binary "$2" "$url"; }
    q default: "SYSTEM FLUSH LOGS" >/dev/null || fail "ClickHouse not answering on $url"
    for t in query_log query_thread_log query_views_log; do
        got=$(q default: "SELECT engine_full FROM clusterAllReplicas(sanzu, system.tables)
                          WHERE database = 'system' AND name = '$t' FORMAT TSV")
        # Log tables are created on first use: every replica that has one must have the TTL,
        # and query_log (written by the queries above) must exist on both.
        rows=$(echo "$got" | grep -c . || true); ok=$(echo "$got" | grep -c 'TTL event_date + toIntervalDay(15)' || true)
        [ "$rows" = "$ok" ] || fail "system.$t without the 15-day TTL on a replica: $got"
        [ "$t" != query_log ] || [ "$ok" = 2 ] || fail "system.query_log: TTL on $ok of 2 replicas"
    done

    m=sanzu_metrics:sanzu_metrics
    n=$(q "$m" "SELECT count() FROM system.parts WHERE database = 'sanzu' AND active") ||
        fail "sanzu_metrics cannot read system.parts"
    [ "$n" -gt 0 ] || fail "sanzu_metrics sees no sanzu parts (needs SHOW TABLES on sanzu.*)"
    for sql in "SELECT 1 FROM sanzu.flows LIMIT 1" "SELECT 1 FROM sanzu.flows_local LIMIT 1" \
               "SELECT 1 FROM system.query_log LIMIT 1" "INSERT INTO sanzu.flows_local SELECT * FROM sanzu.flows_local LIMIT 0"; do
        out=$(q "$m" "$sql" 2>&1) && fail "sanzu_metrics was allowed: $sql"
        echo "$out" | grep -qE 'ACCESS_DENIED|READONLY' || fail "sanzu_metrics: unexpected error for $sql: $out"
    done

    g=grafana:grafana
    out=$(q "$g" "SELECT 1 FROM system.query_log LIMIT 1" 2>&1) && fail "grafana can read system.query_log"
    got=$(q "$g" "SELECT getSetting('max_execution_time'), getSetting('max_memory_usage') FORMAT TSV")
    [ "$got" = "$(printf '120\t1000000000')" ] || fail "grafana profile limits: got '$got'"
    for s in "max_execution_time = 301" "max_memory_usage = 1000000001" "readonly = 0"; do
        out=$(q "$g" "SELECT 1 SETTINGS $s" 2>&1) && fail "grafana could raise $s"
        echo "$out" | grep -qE 'SETTING_CONSTRAINT_VIOLATION|READONLY' || fail "grafana $s: unexpected error: $out"
    done
}

case "${1:-}" in
    static) static ;;
    live) live ;;
    *) echo "usage: $0 static|live" >&2; exit 2 ;;
esac
