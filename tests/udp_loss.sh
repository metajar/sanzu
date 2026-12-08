#!/bin/sh
# UDP loss ahead of the collector (PRD M4) against a RUNNING stack (make up); never starts or
# stops it. Floods goflow2:2055 from a throwaway container on the compose network until the
# kernel overflows goflow2's receive buffer, then checks that:
#   1. node_netstat_Udp{,6}_RcvbufErrors{job="goflow2-udp"} rose in Prometheus;
#   2. the recording rules sanzu:collector_udp_rcvbuf_drops:rate1m and
#      sanzu:collector_udp_loss:ratio_rate5m show the loss;
#   3. goflow2 is still healthy and did not restart.
# The datagrams are junk (not NetFlow): goflow2 logs and counts them as decode errors
# (goflow2_flow_decoder_error_total), too briefly for SanzuCollectorDecodeErrors to fire.
# The flood is a fixed number of datagrams on purpose: whatever goflow2 reads but has not yet
# decoded waits in its in-memory queue (9000 bytes each), so an unbounded flood runs it out of
# memory (goflow2/README.md, UDP loss). 8900-byte datagrams fill the socket buffer quickly.
# Prints the load and the drops seen; on failure the reason, and exits non-zero.
# Env: ENV_FILE (./.env), FLOOD_DATAGRAMS (12000), FLOOD_SENDERS (8).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
PY_IMAGE=python:3.13.18-alpine3.24
DATAGRAMS=${FLOOD_DATAGRAMS:-12000}
SENDERS=${FLOOD_SENDERS:-8}

fail() { echo "udp_loss: FAIL: $*" >&2; exit 1; }

envval() { [ -f "$ENV_FILE" ] && sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1 || true; }
port=$(envval PROMETHEUS_PORT)
PROM="http://127.0.0.1:${port:-9090}"

compose() {
    if [ -f "$ENV_FILE" ]; then
        docker compose --env-file "$ENV_FILE" -f "$ROOT/deploy/docker/compose.yaml" "$@"
    else
        docker compose -f "$ROOT/deploy/docker/compose.yaml" "$@"
    fi
}

# prom EXPR: the value of the first series, as an integer-or-float string; empty if none.
prom() {
    curl -sSf --max-time 10 --data-urlencode "query=$1" "$PROM/api/v1/query" |
        python3 -c 'import json,sys
r = json.load(sys.stdin)["data"]["result"]
v = float(r[0]["value"][1]) if r else None
print("" if v is None else int(v) if v == int(v) else v)'
}
gt() { [ -n "$1" ] && awk -v a="$1" -v b="$2" 'BEGIN { exit !(a + 0 > b + 0) }'; }

DROPS='sum(node_netstat_Udp_RcvbufErrors{job="goflow2-udp"}) + (sum(node_netstat_Udp6_RcvbufErrors{job="goflow2-udp"}) or vector(0))'

goflow2=$(compose ps -q goflow2)
[ -n "$goflow2" ] || fail "goflow2 is not running (make up)"
net=$(docker inspect -f '{{range $k, $_ := .NetworkSettings.Networks}}{{$k}}{{end}}' "$goflow2")
state() { docker inspect -f '{{.State.StartedAt}} {{.State.Status}}' "$goflow2"; }
started=$(state)

# Two scrapes of the target, so the rate has a sample from before the flood.
i=0
until gt "$(prom 'min(count_over_time(node_netstat_Udp_RcvbufErrors{job="goflow2-udp"}[1m]))')" 1; do
    i=$((i + 1))
    [ "$i" -le 20 ] || fail "Prometheus ($PROM) has no node_netstat_Udp_RcvbufErrors{job=\"goflow2-udp\"}"
    sleep 3
done
before=$(prom "$DROPS")

echo "udp_loss: load: $(uptime)"
docker image inspect "$PY_IMAGE" >/dev/null 2>&1 || docker pull -q "$PY_IMAGE" >/dev/null || fail "cannot pull $PY_IMAGE"

flood() {
    docker run --rm -i --network "$net" "$PY_IMAGE" python3 -I - "$DATAGRAMS" "$SENDERS" <<'PY'
import multiprocessing, socket, sys

def send(count):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.connect(("goflow2", 2055))
    junk = b"\xff" * 8900
    for _ in range(count):
        s.send(junk)

total, senders = int(sys.argv[1]), int(sys.argv[2])
procs = [multiprocessing.Process(target=send, args=(total // senders,)) for _ in range(senders)]
for p in procs:
    p.start()
for p in procs:
    p.join()
sys.exit(any(p.exitcode for p in procs))
PY
}

t0=$(date +%s)
# A fast host may keep up with one burst: try up to three, 15 s (one scrape) or more apart.
rose=""
for attempt in 1 2 3; do
    flood || fail "flood container failed"
    i=0
    while [ "$i" -lt 8 ]; do
        sleep 3
        after=$(prom "$DROPS")
        if gt "$after" "$before"; then rose=1; break; fi
        i=$((i + 1))
    done
    [ -z "$rose" ] || break
done
[ "$(state)" = "$started" ] || fail "goflow2 restarted during the flood (was: $started; now: $(state))"
[ -n "$rose" ] || fail "RcvbufErrors did not rise after $attempt floods of $DATAGRAMS datagrams (still ${after:-no data})"

# The recording rules are evaluated every 15 s. Only samples recorded since the flood count.
i=0
while :; do
    since="$(($(date +%s) - t0 + 1))s"
    rate=$(prom "max(max_over_time(sanzu:collector_udp_rcvbuf_drops:rate1m[$since]))")
    ratio=$(prom "max(max_over_time(sanzu:collector_udp_loss:ratio_rate5m[$since]))")
    gt "$rate" 0 && gt "$ratio" 0 && break
    i=$((i + 1))
    [ "$i" -le 15 ] || fail "recording rules did not show the loss (drop rate '${rate}', ratio '${ratio}')"
    sleep 3
done

health=$(docker inspect -f '{{.State.Health.Status}}' "$goflow2")
[ "$health" = healthy ] || fail "goflow2 is $health after the flood"
[ "$(state)" = "$started" ] || fail "goflow2 restarted after the flood (was: $started; now: $(state))"

echo "udp_loss: ok: kernel dropped $((after - before)) datagrams ($((attempt * DATAGRAMS)) sent in $attempt burst(s)); peak $rate drops/s (1m), loss ratio $ratio (5m); goflow2 healthy"
echo "udp_loss: load after: $(uptime)"
