#!/bin/sh
# End-to-end smoke test for the full Docker stack (run after `make up`; `make smoke` does both).
# Within 60 s: generated flows are in sanzu.flows and on both replicas' flows_local, from every
# generator replica's address, with nonzero bytes in aggregate; flows-dlq stays empty; Connect
# /ready is 200; the Grafana ClickHouse datasource health check is OK.
# Quiet on success; non-zero with a reason on failure. Ports come from .env (or compose defaults).
# Env overrides: ENV_FILE (./.env), TIMEOUT seconds (60).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
TIMEOUT="${TIMEOUT:-60}"

fail() { echo "smoke: FAIL: $*" >&2; exit 1; }

envget() { # envget NAME DEFAULT
    _v=""
    [ -f "$ENV_FILE" ] && _v=$(sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1)
    echo "${_v:-$2}"
}
CH_PORT=$(envget CLICKHOUSE_HTTP_PORT 8123)
CONNECT_PORT=$(envget CONNECT_HTTP_PORT 4195)
GRAFANA_PORT=$(envget GRAFANA_PORT 3000)

if [ -f "$ENV_FILE" ]; then
    compose() { docker compose --env-file "$ENV_FILE" -f "$ROOT/deploy/docker/compose.yaml" "$@"; }
else
    compose() { docker compose -f "$ROOT/deploy/docker/compose.yaml" "$@"; }
fi

q() { curl -sS --fail-with-body --data-binary "$1" "http://localhost:$CH_PORT/"; }

dlq_count() {
    compose exec -T kafka sh -c 'KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server kafka:9092 --topic flows-dlq' 2>/dev/null \
        | awk -F: '{s += $3} END {print s + 0}'
}

# Connect ready.
code=$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:$CONNECT_PORT/ready") || true
[ "$code" = "200" ] || fail "connect /ready on port $CONNECT_PORT returned '$code', want 200"

dlq_before=$(dlq_count)

# Exporter addresses we expect: each generator replica's container IP, as IPv4-mapped IPv6.
want_exporters=""
for id in $(compose ps -q generator); do
    ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id")
    [ -n "$ip" ] && want_exporters="$want_exporters ::ffff:$ip"
done
[ -n "$want_exporters" ] || fail "no running generator containers"

# Poll until flows show up everywhere or the deadline passes.
start=$(date +%s)
last=""
while :; do
    total=$(q "SELECT count() FROM sanzu.flows" 2>/dev/null || echo 0)
    replicas=$(q "SELECT hostName(), count() FROM clusterAllReplicas(sanzu, sanzu.flows_local)
                  GROUP BY 1 HAVING count() > 0 ORDER BY 1 FORMAT CSV" 2>/dev/null | tr -d '"' | cut -d, -f1 | tr '\n' ' ')
    have=$(q "SELECT DISTINCT toString(exporter_address) FROM sanzu.flows FORMAT TSV" 2>/dev/null | tr '\n' ' ')
    bytes=$(q "SELECT sum(bytes) FROM sanzu.flows" 2>/dev/null || echo 0)
    missing=""
    for e in $want_exporters; do
        case " $have " in *" $e "*) ;; *) missing="$missing $e" ;; esac
    done
    if [ "${total:-0}" -gt 0 ] && [ "$replicas" = "clickhouse-01 clickhouse-02 " ] \
        && [ -z "$missing" ] && [ "${bytes:-0}" -gt 0 ]; then
        break
    fi
    last="rows=$total replicas_with_rows='$replicas' missing_exporters='$missing' (seen: $have) sum_bytes=$bytes"
    [ $(( $(date +%s) - start )) -lt "$TIMEOUT" ] || fail "flows not in ClickHouse within ${TIMEOUT}s: $last"
    sleep 2
done

# DLQ stays empty in steady state.
dlq_after=$(dlq_count)
[ "$dlq_before" = "0" ] && [ "$dlq_after" = "0" ] \
    || fail "flows-dlq not empty: $dlq_before messages before, $dlq_after after"

# Grafana datasource health.
health=$(curl -sS -u admin:admin "http://localhost:$GRAFANA_PORT/api/datasources/uid/clickhouse/health" 2>&1) \
    || fail "Grafana datasource health request failed: $health"
echo "$health" | grep -q '"status":"OK"' || fail "Grafana datasource health not OK: $health"

exit 0
