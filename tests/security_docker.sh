#!/bin/sh
# Security checks for the Docker stack. Quiet on success; non-zero with a reason on failure.
#   tests/security_docker.sh static   no stack: every published port binds to 127.0.0.1 by
#                                     default and BIND_ADDR / FLOW_BIND_ADDR override it
#   tests/security_docker.sh live     running stack (make up): published ports on loopback,
#                                     every system log has a TTL (query text 15 d, others 7 d),
#                                     text_log has no debug lines, the Prometheus user
#                                     sanzu_metrics sees system.parts and runs the
#                                     clickhouse-exporters scrape query but reads no raw flows,
#                                     no other rollup columns and no query_log, the Grafana
#                                     user's limits cannot be raised; the forensics user reads
#                                     sanzu only, writes nothing, limits cannot be raised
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
    # The demo fragment (demo.yaml) is part of the stack and publishes nothing: it reaches
    # goflow2 on the compose network only.
    env -u BIND_ADDR -u FLOW_BIND_ADDR docker compose -f "$COMPOSE_FILE_PATH" config --format json |
        python3 -c 'import json,sys
s = json.load(sys.stdin)["services"].get("flowgen")
sys.exit("flowgen service missing from compose.yaml" if s is None else
         "flowgen publishes ports: %s" % s["ports"] if s.get("ports") else
         "flowgen is not on the compose network" if s.get("network_mode") else
         "flowgen capabilities: want drop ALL + add NET_RAW only" if
         (s.get("cap_drop"), s.get("cap_add")) != (["ALL"], ["NET_RAW"]) else 0)' ||
        fail "demo fragment check failed"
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
        [ "$t" != query_log ] || [ "$ok" = 2 ] || fail "system.$t: TTL on $ok of 2 replicas"
    done
    # Every other system log expires after 7 days (config.d/sanzu.xml): any *_log MergeTree table
    # on any replica without it fails, so a log a new ClickHouse version adds is caught too. Tables
    # renamed by ClickHouse after a definition change (<name>_0, _1, ...) are left to the operator.
    bad=$(q default: "SELECT hostName(), name, engine_full FROM clusterAllReplicas(sanzu, system.tables)
                      WHERE database = 'system' AND endsWith(name, '_log') AND engine LIKE '%MergeTree'
                        AND name NOT IN ('query_log', 'query_thread_log', 'query_views_log')
                        AND position(engine_full, '_date + toIntervalDay(7)') = 0
                      FORMAT TSV")
    [ -z "$bad" ] || fail "system logs without the 7-day TTL: $bad"
    n=$(q default: "SELECT count() FROM clusterAllReplicas(sanzu, system.tables)
                    WHERE database = 'system' AND endsWith(name, '_log') AND engine LIKE '%MergeTree'")
    [ "$n" -ge 30 ] || fail "only $n system log tables on the two replicas: is SYSTEM FLUSH LOGS creating them?"
    # The server log level is information: text_log (same level) has nothing below it.
    dbg=$(q default: "SELECT count() FROM clusterAllReplicas(sanzu, system.text_log)
                      WHERE level IN ('Debug', 'Trace', 'Test') AND event_time > now() - INTERVAL 10 MINUTE")
    [ "$dbg" = 0 ] || fail "system.text_log holds $dbg debug/trace lines from the last 10 minutes (logger level not information?)"

    m=sanzu_metrics:sanzu_metrics
    n=$(q "$m" "SELECT count() FROM system.parts WHERE database = 'sanzu' AND active") ||
        fail "sanzu_metrics cannot read system.parts"
    [ "$n" -gt 0 ] || fail "sanzu_metrics sees no sanzu parts (needs SHOW TABLES on sanzu.*)"
    # The clickhouse-exporters scrape (prometheus/prometheus.yaml) runs as sanzu_metrics.
    sq=$(python3 - "$ROOT/prometheus/prometheus.yaml" <<'PY'
import sys
lines = open(sys.argv[1]).read().splitlines()
i = next(n for n, l in enumerate(lines) if l.strip() == "- job_name: clickhouse-exporters")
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
    out=$(q "$m" "$sq" 2>&1) || fail "sanzu_metrics cannot run the clickhouse-exporters scrape: $out"
    echo "$out" | grep -q '^sanzu_exporter_last_flow_age_seconds{' ||
        fail "clickhouse-exporters scrape as sanzu_metrics returned no exporter series: $out"
    for sql in "SELECT 1 FROM sanzu.flows LIMIT 1" "SELECT 1 FROM sanzu.flows_local LIMIT 1" \
               "SELECT src_as FROM sanzu.flows_1m LIMIT 1" "SELECT dst_country FROM sanzu.flows_1m_local LIMIT 1" \
               "SELECT bytes FROM sanzu.flows_1h LIMIT 1" "SELECT 1 FROM sanzu.flows_5m LIMIT 1" \
               "SELECT 1 FROM system.query_log LIMIT 1" "INSERT INTO sanzu.flows_local SELECT * FROM sanzu.flows_local LIMIT 0"; do
        out=$(q "$m" "$sql" 2>&1) && fail "sanzu_metrics was allowed: $sql"
        echo "$out" | grep -qE 'ACCESS_DENIED|READONLY' || fail "sanzu_metrics: unexpected error for $sql: $out"
    done

    g=grafana:grafana
    out=$(q "$g" "SELECT 1 FROM system.query_log LIMIT 1" 2>&1) && fail "grafana can read system.query_log"
    got=$(q "$g" "SELECT getSetting('max_execution_time'), getSetting('max_memory_usage') FORMAT TSV")
    [ "$got" = "$(printf '120\t1000000000')" ] || fail "grafana profile limits: got '$got'"
    for s in "max_execution_time = 121" "max_memory_usage = 1000000001" "readonly = 0"; do
        out=$(q "$g" "SELECT 1 SETTINGS $s" 2>&1) && fail "grafana could raise $s"
        echo "$out" | grep -qE 'SETTING_CONSTRAINT_VIOLATION|READONLY' || fail "grafana $s: unexpected error: $out"
    done

    # The forensics lane's user: the same grants as grafana, nothing more.
    f=grafana_forensics:grafana_forensics
    q "$f" "SELECT 1 FROM sanzu.flows LIMIT 1" >/dev/null || fail "grafana_forensics cannot read sanzu.flows"
    for sql in "SELECT 1 FROM system.query_log LIMIT 1" "INSERT INTO sanzu.flows_local SELECT * FROM sanzu.flows_local LIMIT 0" \
               "DROP TABLE sanzu.flows_local" "CREATE TABLE sanzu.forensics_probe (x UInt8) ENGINE = Memory"; do
        out=$(q "$f" "$sql" 2>&1) && fail "grafana_forensics was allowed: $sql"
        echo "$out" | grep -qE 'ACCESS_DENIED|READONLY' || fail "grafana_forensics: unexpected error for $sql: $out"
    done
    got=$(q "$f" "SELECT getSetting('max_execution_time'), getSetting('max_memory_usage'), getSetting('max_memory_usage_for_user') FORMAT TSV")
    [ "$got" = "$(printf '600\t800000000\t1200000000')" ] || fail "forensics profile limits: got '$got'"
    for s in "max_execution_time = 601" "max_memory_usage = 800000001" "max_memory_usage = 0" \
             "max_memory_usage_for_user = 1200000001" "max_memory_usage_for_user = 0" "readonly = 0"; do
        out=$(q "$f" "SELECT 1 SETTINGS $s" 2>&1) && fail "grafana_forensics could set $s"
        echo "$out" | grep -qE 'SETTING_CONSTRAINT_VIOLATION|READONLY' || fail "grafana_forensics $s: unexpected error: $out"
    done
}

case "${1:-}" in
    static) static ;;
    live) live ;;
    *) echo "usage: $0 static|live" >&2; exit 2 ;;
esac
