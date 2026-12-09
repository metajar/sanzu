#!/bin/sh
# End-to-end test of the Sanzu enrichers on the running Docker stack (`make test-enrichers-e2e`
# starts it). It adds deploy/docker/enrichers-demo.yaml (NetBox test double, netbox_device,
# netbox_interface by ifIndex, customer), then:
#   A  sends known flows: enriched columns; flags only where the rules say so; demo flows enriched
#   B  stops the NetBox double: flows keep coming, values still from the table, no flag
#   C  waits past stale_after: same values, flagged :stale
#   D  restarts Connect (double still down): values from the snapshot, :stale
#   E  recreates Connect without snapshots (double still down): :unavailable, no values
# and flows-dlq receives nothing throughout. sync_interval, stale_after and preload_wait are
# shortened by mounting a copy of connect/enrichers/ with those settings added.
# Afterwards the double is removed and Connect is recreated as `make up` runs it.
# Env: ENV_FILE (.env), E2E_STALE_AFTER (40s), E2E_KEEP_GOING=1 (report every failure), E2E_KEEP=1
# (leave the demo running).
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
ENV_FILE=${ENV_FILE:-$ROOT/.env}
STALE_AFTER=${E2E_STALE_AFTER:-40s}
TIMEOUT=${TIMEOUT:-60}
KCAT_IMAGE=${KCAT_IMAGE:-edenhill/kcat:1.7.1}
failures=0

tmp=$(mktemp -d)
chmod 755 "$tmp" # Connect (uid 10001) reads the enricher settings from here
fail() {
  echo "enrichers_e2e: FAIL: $*" >&2
  failures=1
  [ "${E2E_KEEP_GOING:-0}" = 1 ] || exit 1
}
die() { echo "enrichers_e2e: FAIL: $*" >&2; [ -s "$tmp/out" ] && tail -20 "$tmp/out" >&2; exit 1; }
say() { [ "${E2E_VERBOSE:-0}" = 1 ] && echo "enrichers_e2e: $* ($(date +%T), load$(uptime | sed 's/.*average://'))" >&2 || true; }

# Every variable the enricher YAMLs and deploy/enrichers.env name reaches the Connect container.
want_env=$({ grep -ho '\${SANZU_ENRICH_[A-Z0-9_]*' connect/enrichers/*.yaml | cut -c3-
             sed -n 's/^\(SANZU_ENRICH_[A-Z0-9_]*\)=.*/\1/p' deploy/enrichers.env; } | sort -u)
have_env=$(docker compose -f deploy/docker/compose.yaml config --format json |
  python3 -c 'import json, sys; print("\n".join(json.load(sys.stdin)["services"]["connect"]["environment"]))')
for v in $want_env; do
  echo "$have_env" | grep -qx "$v" || fail "the Connect service does not accept $v (make enrichers-gen)"
done

envget() {
  _v=""
  [ -f "$ENV_FILE" ] && _v=$(sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1)
  echo "${_v:-$2}"
}
CH_PORT=$(envget CLICKHOUSE_HTTP_PORT 8123)
CONNECT_PORT=$(envget CONNECT_HTTP_PORT 4195)
PROJECT=$(envget COMPOSE_PROJECT_NAME docker)
NET=${PROJECT}_default
env_arg=""
[ -f "$ENV_FILE" ] && env_arg="--env-file $ENV_FILE"
# shellcheck disable=SC2086  # word splitting intended
base() { docker compose $env_arg -f "$ROOT/deploy/docker/compose.yaml" "$@"; }
demo() { base -f "$ROOT/deploy/docker/enrichers-demo.yaml" -f "$tmp/override.yaml" "$@"; }
q() { curl -sS --fail-with-body --data-binary "$1" "http://localhost:$CH_PORT/"; }
dlq_count() {
  base exec -T kafka sh -c 'KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:9092 --topic flows-dlq' 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}

code=$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:$CONNECT_PORT/ready") || true
[ "$code" = "200" ] || die "connect /ready on port $CONNECT_PORT returned '$code' (is the stack up? make up)"

# Own image tags: sanzu-connect:<VERSION> is shared by every checkout on the host.
connect_image=sanzu-connect:e2e-$PROJECT
double_image=sanzu-netbox-double:e2e-$PROJECT
DOCKER_BUILDKIT=1 docker build -q --target connect -t "$connect_image" -f enrichers/build/Dockerfile enrichers >"$tmp/out" 2>&1 ||
  die "building the Connect image"
DOCKER_BUILDKIT=1 docker build -q -t "$double_image" -f deploy/docker/netbox-double.Dockerfile enrichers >"$tmp/out" 2>&1 ||
  die "building the NetBox double"

mkdir "$tmp/enrichers"
for f in connect/enrichers/*.yaml; do
  name=$(basename "$f" .yaml)
  cp "$f" "$tmp/enrichers/"
  printf '\n  sync_interval: 5s\n  stale_after: %s\n  preload_wait: 10s\n' "$STALE_AFTER" >>"$tmp/enrichers/$name.yaml"
done
chmod 755 "$tmp/enrichers"; chmod 644 "$tmp"/enrichers/*.yaml
cat >"$tmp/override.yaml" <<EOF
services:
  connect:
    image: $connect_image
    volumes:
      - $tmp/enrichers:/connect/enrichers:ro
  netbox-double:
    image: $double_image
EOF

cleanup() {
  rc=$?
  trap - EXIT INT TERM
  if [ "${E2E_KEEP:-0}" != 1 ]; then
    demo rm -sfv netbox-double >/dev/null 2>&1 || true
    base up -d --no-deps --force-recreate --wait connect >/dev/null 2>&1 ||
      { echo "enrichers_e2e: could not restore Connect" >&2; rc=1; }
    docker rmi "$connect_image" "$double_image" >/dev/null 2>&1 || true
  fi
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# send PHASE: three flows, told apart by src_port = <phase>0<n>; dst_port marks this run.
RUN_PORT=$((20000 + $$ % 20000))
send() {
  rm -rf "$tmp/bin"; mkdir "$tmp/bin"
  python3 - "$tmp/bin" "$1" "$RUN_PORT" <<'PY' || die "encoding flows"
import ipaddress, sys, time
sys.path.insert(0, "loadtest")
import flowpb
out, phase, run_port = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
now = time.time_ns()
ip = lambda a: ipaddress.ip_address(a).packed
flows = {
    # known exporter and interfaces; customer source, public destination
    1: ("192.0.2.1", 1, 2, "10.0.1.200", "8.8.8.8"),
    # unknown in-interface; source in own_ranges without a customer, customer destination
    2: ("192.0.2.1", 99, 1, "10.99.0.1", "192.0.2.10"),
    # exporter NetBox does not know; public source and destination
    3: ("192.0.2.99", 1, 2, "8.8.4.4", "198.51.100.7"),
}
for n, (exporter, in_if, out_if, src, dst) in flows.items():
    f = {"type": "IPFIX", "time_received_ns": now, "time_flow_start_ns": now, "time_flow_end_ns": now,
         "sampling_rate": 1, "sampler_address": ip(exporter), "bytes": 424242, "packets": 1,
         "src_addr": ip(src), "dst_addr": ip(dst), "etype": 2048, "proto": 6,
         "src_port": phase * 100 + n, "dst_port": run_port, "in_if": in_if, "out_if": out_if}
    open(f"{out}/{n}.bin", "wb").write(flowpb.record(flowpb.encode(f)))
PY
  chmod 755 "$tmp/bin"; chmod 644 "$tmp"/bin/*
  docker run --rm --network "$NET" -v "$tmp/bin:/w:ro" "$KCAT_IMAGE" \
    -b kafka:9092 -t flows-raw -P /w/1.bin /w/2.bin /w/3.bin >"$tmp/out" 2>&1 || die "kcat produce to flows-raw"
}

# The row of flow N of a phase: the enricher columns and only the enrichers' flags, sorted.
row() { # row PHASE N
  q "SELECT exporter_nb_name, exporter_nb_site, exporter_nb_role, exporter_nb_tenant,
       in_if_nb_name, in_if_nb_description, in_if_nb_speed, in_if_nb_tags,
       out_if_nb_name, out_if_nb_description,
       src_customer_id, src_customer_name, dst_customer_id, dst_customer_name,
       arraySort(arrayFilter(x -> match(x, '^(netbox_device|netbox_interface|customer|enrichers)(:|$)'), enrich_missing))
     FROM sanzu.flows
     WHERE src_port = $1 * 100 + $2 AND dst_port = $RUN_PORT AND bytes = 424242 AND time_received > now() - 600
     LIMIT 1 FORMAT TSV"
}

# expect WHAT PHASE N <TSV fields...>: wait for the row, then compare it once.
expect() {
  what=$1 phase=$2 n=$3
  shift 3
  want=$(printf '%s\t' "$@"); want=${want%?}
  end=$(($(date +%s) + TIMEOUT))
  got=""
  while [ -z "$got" ]; do
    got=$(row "$phase" "$n" 2>"$tmp/out") || die "query: $(cat "$tmp/out")"
    [ -n "$got" ] && break
    [ "$(date +%s)" -lt "$end" ] || { fail "$what: flow $n not in sanzu.flows after ${TIMEOUT}s"; return 0; }
    sleep 1
  done
  [ "$got" = "$want" ] || fail "$what, flow $n
  want: $want
  got:  $got"
}

# The enriched values of flows 1 and 2, the same in every phase that has a table.
E1_NB="edge-2 north edge sanzu-demo ge-0/0/0 peering-ix 1000000000 ['external'] ge-0/0/1 office-lan"
expect1() { # expect1 WHAT PHASE FLAGS
  # shellcheck disable=SC2086
  expect "$1" "$2" 1 $E1_NB C-1003 'Globex Analytics' '' '' "$3"
}

say "starting the demo overlay"
demo up -d --wait netbox-double >"$tmp/out" 2>&1 || die "starting the NetBox double"
demo up -d --no-deps --force-recreate --wait connect >"$tmp/out" 2>&1 || die "starting Connect with enrichers"
dlq_before=$(dlq_count)

say "A: NetBox up"
send 1
expect1 "A enriched" 1 "[]"
# Outputs tagged `rollup` are keys of the three rollups: the enriched values are in flows_1m/5m/1h and
# per key the rollups hold exactly what the raw rows hold (customer id and site are rollup keys).
for t in 1m 5m 1h; do
  end=$(($(date +%s) + TIMEOUT))
  while :; do
    got=$(q "SELECT sum(bytes), sum(flow_count) FROM sanzu.flows_$t WHERE src_customer_id = 'C-1003' AND exporter_nb_site = 'north' FORMAT TSV") ||
      die "query flows_$t: $got"
    want=$(q "SELECT sum(bytes), count() FROM sanzu.flows WHERE src_customer_id = 'C-1003' AND exporter_nb_site = 'north' FORMAT TSV")
    [ -n "$got" ] && [ "$got" = "$want" ] && [ "${got%%	*}" -ge 424242 ] && break
    [ "$(date +%s)" -lt "$end" ] || { fail "A: flows_$t holds '$got' for customer C-1003 at site north, raw has '$want'"; break; }
    sleep 1
  done
done
# SanzuEnricherDataStale compares each listed enricher's data age with this gauge: without it the
# alert is silently dead. 5 = the sync_interval of the mounted test copy.
metrics=$(curl -sf "http://localhost:$CONNECT_PORT/metrics") || die "reading Connect's metrics"
for e in customer netbox_device netbox_interface; do
  echo "$metrics" | grep -q "^sanzu_enrich_sync_interval_seconds{.*processor=\"$e\".*} 5\$" ||
    fail "A: no sanzu_enrich_sync_interval_seconds of 5 for $e"
done
expect "A unknown interface is flagged netbox_interface; own range without customer is flagged customer" 1 2 \
  edge-2 north edge sanzu-demo '' '' 0 '[]' ge-0/0/0 peering-ix '' '' C-1005 'Umbrella Hosting' "['customer','netbox_interface']"
expect "A unknown exporter; public addresses are not flagged customer" 1 3 \
  '' '' '' '' '' '' 0 '[]' '' '' '' '' '' '' "['netbox_device','netbox_interface']"
# the demo exporters' own traffic (flowgen: sFlow, NetFlow v9, IPFIX) is enriched too
end=$(($(date +%s) + TIMEOUT))
while :; do
  n=$(q "SELECT uniqExact(exporter_nb_name) FROM sanzu.flows WHERE time_received > now() - 30
         AND bytes != 424242 AND exporter_nb_name != '' AND in_if_nb_name != '' FORMAT TSV")
  [ "$n" -ge 4 ] && break
  [ "$(date +%s)" -lt "$end" ] || { fail "A: demo flows from only $n of 4 exporters are enriched"; break; }
  sleep 2
done

say "B: NetBox double stopped"
demo stop netbox-double >"$tmp/out" 2>&1 || die "stopping the double"
send 2
expect1 "B values from the table while NetBox is down" 2 "[]"

say "C: waiting past stale_after"
sleep $((${STALE_AFTER%[smh]} < 120 ? ${STALE_AFTER%[smh]} + 8 : 48))
send 3
expect1 "C stale values are flagged" 3 "['netbox_device:stale','netbox_interface:stale']"
expect "C a miss from a stale table says so" 3 3 \
  '' '' '' '' '' '' 0 '[]' '' '' '' '' '' '' "['netbox_device','netbox_device:stale','netbox_interface','netbox_interface:stale']"

say "D: Connect restarted, NetBox still down"
demo restart connect >"$tmp/out" 2>&1 || die "restarting Connect"
send 4
expect1 "D warm start from the snapshot" 4 "['netbox_device:stale','netbox_interface:stale']"

say "E: new Connect without snapshots, NetBox still down"
SANZU_ENRICH_SNAPSHOT_DIR='' demo up -d --no-deps --force-recreate --wait connect >"$tmp/out" 2>&1 ||
  die "recreating Connect without snapshots"
send 5
expect "E no table and no NetBox is :unavailable, never a guess" 5 1 \
  '' '' '' '' '' '' 0 '[]' '' '' C-1003 'Globex Analytics' '' '' "['netbox_device:unavailable','netbox_interface:unavailable']"

dlq_after=$(dlq_count)
[ "$dlq_after" = "$dlq_before" ] || fail "flows-dlq grew from $dlq_before to $dlq_after records"
say "done"
exit "$failures"
