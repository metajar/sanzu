#!/bin/sh
# End-to-end enrichment test for the running Docker stack (`make up` first;
# `make test-enrichment-e2e` does both). Ports and project name come from .env.
#
#  1. Re-stamps the fixture flows in connect/tests/fixtures/*.json with the current
#     time (distinct second per fixture; ClickHouse TTL would drop 2024 rows) and
#     encodes them as goflow2 records with fixtures/gen.yaml in the Connect image:
#       flow_v4               known exporter, known interfaces, private src, global dst
#       flow_v6               known IPv6 exporter, IPv6 hits on every processor
#       flow_unknown_exporter unknown exporter (non-zero ifindex), private src without
#                             own prefix, global IPv6 dst outside the GeoIP test data
#       flow_unknown_ifindex  known exporter, unknown non-zero in_if_index 99
#  2. Produces them to Kafka flows-raw with kcat (in the compose network).
#  3. Within TIMEOUT s (60) finds each one in sanzu.flows with the expected enriched
#     columns and enrich_missing flags (E6: unenrichable flows are stored and
#     flagged, never dropped), and checks flows-dlq received nothing meanwhile.
#  4. Connect /metrics has sanzu_enrich_lookups_total, sanzu_enrich_misses_total,
#     sanzu_enrich_errors_total and sanzu_enrich_data_age_seconds for each of
#     processor="exporter|interface|geoip|prefix".
# Quiet on success; non-zero with a reason on failure.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
ENV_FILE=${ENV_FILE:-$ROOT/.env}
TIMEOUT=${TIMEOUT:-60}
CONNECT_IMAGE=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
KCAT_IMAGE=${KCAT_IMAGE:-edenhill/kcat:1.7.1}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "enrichment_e2e: FAIL: $*" >&2; [ -s "$tmp/out" ] && tail -20 "$tmp/out" >&2; exit 1; }

envget() { # envget NAME DEFAULT
  _v=""
  [ -f "$ENV_FILE" ] && _v=$(sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1)
  echo "${_v:-$2}"
}
CH_PORT=$(envget CLICKHOUSE_HTTP_PORT 8123)
CONNECT_PORT=$(envget CONNECT_HTTP_PORT 4195)
PROJECT=$(envget COMPOSE_PROJECT_NAME docker)
NET=${PROJECT}_default
if [ -f "$ENV_FILE" ]; then
  compose() { docker compose --env-file "$ENV_FILE" -f "$ROOT/deploy/docker/compose.yaml" "$@"; }
else
  compose() { docker compose -f "$ROOT/deploy/docker/compose.yaml" "$@"; }
fi
q() { curl -sS --fail-with-body --data-binary "$1" "http://localhost:$CH_PORT/"; }
dlq_count() {
  compose exec -T kafka sh -c 'KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:9092 --topic flows-dlq' 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}

code=$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:$CONNECT_PORT/ready") || true
[ "$code" = "200" ] || fail "connect /ready on port $CONNECT_PORT returned '$code' (is the stack up? make up)"

# Fixtures in order; expected columns (tab separated, ClickHouse TSV):
# exporter_name in_if_name out_if_name src_as dst_as src_country dst_country src_net_name dst_net_name enrich_missing
fixtures="flow_v4 flow_v6 flow_unknown_exporter flow_unknown_ifindex"
T=$(date +%s)
{
  printf '0\tedge-1\txe-0/0/1\txe-0/0/2\t64500\t64497\t\tAU\tdc1-servers\t\t[]\n'
  printf '1\tcore-1\tlo0\tet-0/0/0\t4200000000\t15169\tDE\tIE\tdc2-v6\t\t[]\n'
  printf "2\t\t\t\t0\t0\t\t\t\t\t['exporter','interface','geoip','prefix']\n"
  printf "3\tedge-1\t\txe-0/0/1\t0\t64496\t\tUS\tdc1-db-replica\t\t['interface']\n"
} >"$tmp/want"

# 1. re-stamp and encode
mkdir -p "$tmp/work/tests/fixtures" "$tmp/bin"
cp -R connect/proto "$tmp/work/proto"
cp connect/tests/fixtures/gen.yaml "$tmp/work/tests/fixtures/"
# shellcheck disable=SC2086  # word splitting intended
python3 - "$T" "$tmp/work/tests/fixtures" $fixtures <<'PY' || fail "re-stamping fixtures"
import json, sys
t, out, names = int(sys.argv[1]), sys.argv[2], sys.argv[3:]
for i, n in enumerate(names):
    f = json.load(open(f"connect/tests/fixtures/{n}.json"))
    old = int(f["time_received_ns"]) // 10**9
    new = t + i
    f["time_received_ns"] = str(new * 10**9 + 123456789)
    for k in ("time_flow_start_ns", "time_flow_end_ns"):
        if k in f:
            f[k] = str(int(f[k]) + (new - old) * 10**9)
    json.dump(f, open(f"{out}/{n}.json", "w"))
PY
docker run --rm --user "$(id -u):$(id -g)" -v "$tmp/work:/connect" "$CONNECT_IMAGE" \
  run /connect/tests/fixtures/gen.yaml >"$tmp/out" 2>&1 || fail "encoding fixtures"
files=""
for n in $fixtures; do
  [ -s "$tmp/work/tests/fixtures/$n.bin" ] || fail "fixture $n.bin was not produced"
  cp "$tmp/work/tests/fixtures/$n.bin" "$tmp/bin/"
  files="$files /w/$n.bin"
done

# 2. produce (one Kafka record per file)
dlq_before=$(dlq_count)
# shellcheck disable=SC2086
docker run --rm --network "$NET" -v "$tmp/bin:/w:ro" "$KCAT_IMAGE" \
  -b kafka:9092 -t flows-raw -P $files >"$tmp/out" 2>&1 || fail "kcat produce to flows-raw"

# 3. rows in ClickHouse
sql="SELECT toUnixTimestamp(time_received) - $T AS i, exporter_name, in_if_name, out_if_name,
       src_as, dst_as, src_country, dst_country, src_net_name, dst_net_name, enrich_missing
FROM sanzu.flows
WHERE time_received BETWEEN toDateTime($T) AND toDateTime($T + 3)
  AND exporter_address IN (toIPv6('::ffff:192.168.1.1'), toIPv6('2001:db8::1'), toIPv6('::ffff:192.0.2.99'))
ORDER BY i LIMIT 1 BY i FORMAT TSV"
start=$(date +%s)
while :; do
  q "$sql" >"$tmp/got" 2>"$tmp/out" || true
  cmp -s "$tmp/got" "$tmp/want" && break
  if [ $(( $(date +%s) - start )) -ge "$TIMEOUT" ]; then
    { echo "--- want (i = fixture index in: $fixtures)"; cat "$tmp/want"; echo "--- got"; cat "$tmp/got"; } >&2
    fail "fixture rows not in sanzu.flows as expected within ${TIMEOUT}s"
  fi
  sleep 2
done

dlq_after=$(dlq_count)
[ "$dlq_after" = "$dlq_before" ] || fail "flows-dlq grew from $dlq_before to $dlq_after messages"

# 4. metrics
curl -sS --fail "http://localhost:$CONNECT_PORT/metrics" >"$tmp/metrics" 2>"$tmp/out" || fail "GET /metrics"
missing=""
for m in sanzu_enrich_lookups_total sanzu_enrich_misses_total sanzu_enrich_errors_total sanzu_enrich_data_age_seconds; do
  for p in exporter interface geoip prefix; do
    grep -Eq "^$m\{([^}]*,)?processor=\"$p\"" "$tmp/metrics" || missing="$missing $m{processor=\"$p\"}"
  done
done
[ -z "$missing" ] || { : >"$tmp/out"; grep '^sanzu_enrich' "$tmp/metrics" >"$tmp/out" || true; fail "missing metric series:$missing"; }
exit 0
