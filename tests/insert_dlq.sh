#!/bin/sh
# Insert-DLQ test for the running Docker stack (`make up` first; `make test-insert-dlq`
# does both). Ports and project name come from .env.
#
#  1. Makes ClickHouse reject specific rows: constraint test_reject (src_port != 31337)
#     on sanzu.flows_local ON CLUSTER sanzu (dropped again on exit).
#  2. Produces GOOD good flows and BAD flows with src_port 31337 to flows-raw in one
#     kcat call (so they share a Connect batch), each with its own time_received second.
#  3. Within TIMEOUT s: every good flow is in sanzu.flows, no bad one is; flows-dlq got
#     exactly BAD new records whose header sanzu_error names the ClickHouse error
#     (Code: 469 ... test_reject); and the sanzu-connect group has committed past the
#     produced records (no endless retry of the batch).
#  4. Transient failure (skip with TRANSIENT=0): clickhouse-01 (Connect's insert
#     endpoint) stopped for DOWN s while good flows are produced: nothing reaches
#     flows-dlq, and the flows are stored after it is back.
# Quiet on success; non-zero with a reason on failure.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
ENV_FILE=${ENV_FILE:-$ROOT/.env}
TIMEOUT=${TIMEOUT:-90}
GOOD=${GOOD:-3}
BAD=${BAD:-2}
DOWN=${DOWN:-20}
TRANSIENT=${TRANSIENT:-1}
CONNECT_IMAGE=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
KCAT_IMAGE=${KCAT_IMAGE:-edenhill/kcat:1.7.1}

tmp=$(mktemp -d)
fail() { echo "insert_dlq: FAIL: $*" >&2; [ -s "$tmp/out" ] && tail -20 "$tmp/out" >&2; exit 1; }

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
kafka() { compose exec -T kafka sh -c "KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/$*" 2>/dev/null; }
dlq_count() { kafka "kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flows-dlq" | awk -F: '{s += $3} END {print s + 0}'; }
# "partition offset" lines: end offsets of flows-raw / committed offsets of sanzu-connect
raw_ends() { kafka "kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flows-raw" | awk -F: '{print $2, $3}'; }
committed() {
  kafka "kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sanzu-connect" |
    awk '$2 == "flows-raw" && $4 ~ /^[0-9]+$/ {print $3, $4}'
}
# committed_past FILE: true when every partition's committed offset >= the end in FILE
committed_past() {
  committed >"$tmp/committed"
  awk 'NR == FNR {c[$1] = $2; next} (($1 in c) ? c[$1] : 0) < $2 + 0 {bad = 1} END {exit bad}' "$tmp/committed" "$1"
}
cleanup() {
  q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT IF EXISTS test_reject" >/dev/null 2>&1 || true
  compose start clickhouse-01 >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

code=$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:$CONNECT_PORT/ready") || true
[ "$code" = "200" ] || fail "connect /ready on port $CONNECT_PORT returned '$code' (is the stack up? make up)"

# encode N flows from flow_v4.json: encode PREFIX T COUNT SRC_PORT -> $tmp/bin/PREFIX-*.bin
mkdir -p "$tmp/work/tests/fixtures" "$tmp/bin"
cp -R connect/proto "$tmp/work/proto"
cp connect/tests/fixtures/gen.yaml "$tmp/work/tests/fixtures/"
encode() {
  rm -f "$tmp"/work/tests/fixtures/*.json "$tmp"/work/tests/fixtures/*.bin
  python3 - "$tmp/work/tests/fixtures" "$@" <<'PY' || fail "writing fixtures"
import json, sys
out, prefix, t, n, port = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
base = json.load(open("connect/tests/fixtures/flow_v4.json"))
for i in range(n):
    f = dict(base)
    s = t + i
    f["time_received_ns"] = str(s * 10**9 + 1)
    f["time_flow_start_ns"] = str((s - 10) * 10**9)
    f["time_flow_end_ns"] = str(s * 10**9)
    f["src_port"] = port
    f["dst_port"] = 40000 + i
    json.dump(f, open(f"{out}/{prefix}-{i}.json", "w"))
PY
  docker run --rm --user "$(id -u):$(id -g)" -v "$tmp/work:/connect" "$CONNECT_IMAGE" \
    run /connect/tests/fixtures/gen.yaml >"$tmp/out" 2>&1 || fail "encoding fixtures"
  cp "$tmp"/work/tests/fixtures/*.bin "$tmp/bin/"
}
produce() { # produce PREFIX...
  _f=""
  for p in "$@"; do for b in "$tmp"/bin/"$p"-*.bin; do _f="$_f /w/$(basename "$b")"; done; done
  # shellcheck disable=SC2086
  docker run --rm --network "$NET" -v "$tmp/bin:/w:ro" "$KCAT_IMAGE" \
    -b kafka:9092 -t flows-raw -P $_f >"$tmp/out" 2>&1 || fail "kcat produce to flows-raw"
}
# rows PORT T N: stored test flows with src_port PORT in seconds [T, T+N)
rows() {
  q "SELECT count() FROM sanzu.flows WHERE time_received >= toDateTime($2) AND time_received < toDateTime($2 + $3)
     AND exporter_address = toIPv6('::ffff:192.168.1.1') AND src_port = $1 AND dst_port BETWEEN 40000 AND 40999"
}
waitfor() { # waitfor DESC CMD...: retry CMD until it succeeds or TIMEOUT passes
  _d=$1; shift; _s=$(date +%s)
  until "$@"; do
    [ $(( $(date +%s) - _s )) -lt "$TIMEOUT" ] || fail "$_d (after ${TIMEOUT}s)"
    sleep 2
  done
}

# 1. constraint
q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu ADD CONSTRAINT test_reject CHECK src_port != 31337" \
  >"$tmp/out" 2>&1 || fail "adding constraint test_reject"

# 2. one batch with good and bad rows (distinct seconds: good T.., bad T+100..)
T=$(date +%s)
encode good "$T" "$GOOD" 443
encode bad "$((T + 100))" "$BAD" 31337
dlq_before=$(dlq_count)
produce good bad
raw_ends >"$tmp/ends"

# 3. assertions
good_stored() { [ "$(rows 443 "$T" "$GOOD")" -ge "$GOOD" ]; }
# after the wait: exactly GOOD (a good row stored twice, e.g. batch INSERT then per-row retry, fails)
waitfor "only $(rows 443 "$T" "$GOOD")/$GOOD good flows of the batch stored" good_stored
dlq_grew() { [ "$(dlq_count)" -ge $((dlq_before + BAD)) ]; }
waitfor "flows-dlq has $(($(dlq_count) - dlq_before))/$BAD new records" dlq_grew
waitfor "sanzu-connect has not committed past the produced records (stuck retrying?)" committed_past "$tmp/ends"
[ "$(rows 31337 "$((T + 100))" "$BAD")" = 0 ] || fail "rejected rows were stored"
n=$(rows 443 "$T" "$GOOD")
[ "$n" -eq "$GOOD" ] || fail "good flows stored $n times, want exactly $GOOD (duplicates)"
n=$(dlq_count)
[ "$n" -eq $((dlq_before + BAD)) ] || fail "flows-dlq grew by $((n - dlq_before)), want $BAD"
docker run --rm --network "$NET" "$KCAT_IMAGE" -b kafka:9092 -t flows-dlq -C -e -q \
  -o "-$BAD" -f '%h\n' >"$tmp/hdr" 2>"$tmp/out" || fail "reading flows-dlq"
cp "$tmp/hdr" "$tmp/out"
hits=$(grep -c 'sanzu_error=.*Code: 469.*test_reject' "$tmp/hdr" || true)
# -o -N reads the last N of every partition: count matching headers, at least BAD
[ "$hits" -ge "$BAD" ] || fail "want $BAD flows-dlq records with sanzu_error naming Code 469 test_reject, got $hits"
q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT test_reject" >"$tmp/out" 2>&1 ||
  fail "dropping constraint test_reject"

# 4. transient failure: nothing to the DLQ, rows stored once ClickHouse is back
[ "$TRANSIENT" = 1 ] || exit 0
T2=$(( $(date +%s) + 200 ))
encode down "$T2" "$GOOD" 443
dlq_before=$(dlq_count)
compose stop clickhouse-01 >"$tmp/out" 2>&1 || fail "stopping clickhouse-01"
produce down
sleep "$DOWN"
compose start clickhouse-01 >"$tmp/out" 2>&1 || fail "starting clickhouse-01"
t_up=$(date +%s)
down_stored() { [ "$(rows 443 "$T2" "$GOOD" 2>/dev/null || echo 0)" -ge "$GOOD" ]; }
waitfor "flows produced while clickhouse-01 was down not stored after restart" down_stored
sleep 5 # let any late duplicate land before the exact check
n=$(rows 443 "$T2" "$GOOD")
[ "$n" -eq "$GOOD" ] || fail "outage flows stored $n times, want exactly $GOOD (duplicates)"
[ -z "${VERBOSE:-}" ] || echo "insert_dlq: outage flows stored $(( $(date +%s) - t_up ))s after clickhouse-01 start"
n=$(dlq_count)
[ "$n" -eq "$dlq_before" ] || fail "flows-dlq grew by $((n - dlq_before)) while clickhouse-01 was down"
exit 0
