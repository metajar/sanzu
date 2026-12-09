#!/bin/sh
# UDP loss ahead of the collector (PRD M4) against a RUNNING stack (make up); never starts or
# stops it. Floods goflow2:2055 from a throwaway container on the compose network until the
# kernel overflows goflow2's receive buffer, then checks that:
#   1. node_netstat_Udp{,6}_RcvbufErrors{job="goflow2-udp"} rose in Prometheus;
#   2. the recording rules sanzu:collector_udp_rcvbuf_drops:rate1m and
#      sanzu:collector_udp_loss:ratio_rate5m show the loss;
#   3. goflow2 is still healthy and did not restart.
# Then a second, decode-heavy flood checks the collector's queue bound (goflow2/README.md,
# "Queue bound"): paced so the queue overflows for 30 s, which OOM-kills an unbounded
# goflow2 (goflow2's default queue is 1,000,000 packets x ~9 kB per listener; measured:
# kernel oom-kill at 253 MB anon and a docker restart, RestartCount +1, within ~1 s). With
# the shipped queue_size the collector must stay up and count the excess instead:
#   4. goflow2_flow_dropped_packets_total rose (read from goflow2's own /metrics);
#   5. the SanzuCollectorReceiveDrops expression
#      (sum by (instance) (increase(goflow2_flow_dropped_packets_total[5m])) > 0, for: 1m,
#      so the alert is pending, not firing yet) is > 0 in Prometheus;
#   6. goflow2 is still healthy, did not restart and was not OOM-killed.
# The first flood's datagrams are junk (not NetFlow): goflow2 logs and counts them as decode
# errors (goflow2_flow_decoder_error_total), too briefly for SanzuCollectorDecodeErrors to
# fire. The flood is a fixed number of datagrams on purpose: whatever goflow2 reads but has
# not yet decoded waits in its in-memory queue (9000 bytes each), so an unbounded flood runs
# it out of memory (goflow2/README.md, UDP loss). 8900-byte datagrams fill the socket buffer
# quickly. The second flood's datagrams are NetFlow v9 with ~2200 tiny data flow sets whose
# templates never arrive: decoding costs ~200 us - 1 ms per packet (goflow2 walks every flow
# set; a template miss does not abort the packet) while the read loop keeps pulling packets
# into the queue, so the queue fills on any host. Nothing is produced to Kafka (every packet
# decode-errors; the error logs are muted by goflow2's batch muter).
# Prints the load and the drops seen; on failure the reason, and exits non-zero.
# Env: ENV_FILE (./.env), FLOOD_DATAGRAMS (12000), FLOOD_SENDERS (8),
#      QUEUE_FLOOD_SENDERS (8), QUEUE_FLOOD_RATE (5000), QUEUE_FLOOD_SECONDS (30).
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
PY_IMAGE=python:3.13.18-alpine3.24
DATAGRAMS=${FLOOD_DATAGRAMS:-12000}
SENDERS=${FLOOD_SENDERS:-8}
Q_SENDERS=${QUEUE_FLOOD_SENDERS:-8}
Q_RATE=${QUEUE_FLOOD_RATE:-5000}
Q_SECONDS=${QUEUE_FLOOD_SECONDS:-30}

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
restarts=$(docker inspect -f '{{.RestartCount}}' "$goflow2")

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

# --- Queue bound (goflow2/README.md, "Queue bound") --------------------------------------
# goflow2's own view of the drops, read from its /metrics (published ports and Prometheus
# scrapes are not needed for this; the metric series restarts at 0 if the container restarts,
# which the state checks below would catch anyway).
qdrops() {
    docker exec "$goflow2" wget -q -O- http://127.0.0.1:8080/metrics |
        awk '/^goflow2_flow_dropped_packets_total/ {s += $NF} END {printf "%.0f", s + 0}'
}
qbefore=$(qdrops)

# 8 senders x 5000 pps x 30 s: the arrival rate (40 kpps) is far above what the 2 decode
# workers can drain (~2-10 kpps), so the queue stays full and drops for the whole 30 s -
# long enough to span two Prometheus scrapes (15 s), which the alert expression needs to
# see an increase. On an unbounded goflow2 the same flood OOM-kills it within ~1 s
# (the queue grows at ~30 kpps and 28k queued packets already exceed the 256M limit).
docker run --rm -i --network "$net" "$PY_IMAGE" python3 -I - "$Q_SENDERS" "$Q_RATE" "$Q_SECONDS" <<'PY'
import multiprocessing, socket, struct, sys, time

# 8900 B NetFlow v9 junk: 20-byte header + 2220 four-byte data flow sets (template id 257,
# length 4), whose template never arrives. goflow2 walks every flow set and joins one error
# per set: ~200 us - 1 ms of decode per packet, no flow produced.
def packet(seq):
    sets = struct.pack("!HH", 257, 4) * 2220  # 20 + 4*2220 = 8900
    return struct.pack("!HHIIII", 9, 1, 1000, int(time.time()) & 0xFFFFFFFF, seq, 256) + sets

def send(rate, seconds, seq0):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
    s.connect(("goflow2", 2055))
    pkt = packet(seq0)
    period = 1.0 / rate
    end = time.monotonic() + seconds
    nxt = time.monotonic()
    while time.monotonic() < end:
        for _ in range(50):
            s.send(pkt)
            nxt += period
            if time.monotonic() >= end:
                break
        wait = nxt - time.monotonic()
        if wait > 0:
            time.sleep(wait)

senders, rate, seconds = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
procs = [multiprocessing.Process(target=send, args=(rate, seconds, i * 1000)) for i in range(senders)]
for p in procs:
    p.start()
for p in procs:
    p.join()
sys.exit(any(p.exitcode for p in procs))
PY

# The drops happen while the flood runs; the counter is final once the senders exit. The
# queue (queue_size packets) drains at decode speed, so goflow2 settles within seconds.
i=0
while :; do
    qafter=$(qdrops)
    gt "$qafter" "$qbefore" && break
    i=$((i + 1))
    [ "$i" -le 6 ] || fail "goflow2_flow_dropped_packets_total did not rise (${qafter:-no data}; the queue bound is missing from deploy/docker/collector.yaml?)"
    sleep 3
done

# SanzuCollectorReceiveDrops' expression (its for: is 1m: the alert goes pending now and
# fires only if the expression keeps being true; the increase window holds it for 5 minutes).
i=0
while :; do
    qd=$(prom 'sum by (instance) (increase(goflow2_flow_dropped_packets_total[5m]))')
    gt "$qd" 0 && break
    i=$((i + 1))
    [ "$i" -le 10 ] || fail "the SanzuCollectorReceiveDrops expression is not > 0 in Prometheus (increase: '${qd:-no data}')"
    sleep 3
done

health=$(docker inspect -f '{{.State.Health.Status}}' "$goflow2")
[ "$health" = healthy ] || fail "goflow2 is $health after the queue flood"
[ "$(state)" = "$started" ] || fail "goflow2 restarted during the queue flood (was: $started; now: $(state)): the unbounded queue OOM-killed it"
docker inspect -f '{{.State.OOMKilled}}' "$goflow2" | grep -qx false || fail "goflow2 was OOM-killed by the queue flood"
[ "$(docker inspect -f '{{.RestartCount}}' "$goflow2")" = "$restarts" ] ||
    fail "goflow2 restarted during the queue flood (RestartCount $restarts -> $(docker inspect -f '{{.RestartCount}}' "$goflow2"))"

echo "udp_loss: ok: kernel dropped $((after - before)) datagrams ($((attempt * DATAGRAMS)) sent in $attempt burst(s)); peak $rate drops/s (1m), loss ratio $ratio (5m); queue flood: $((Q_SENDERS * Q_RATE * Q_SECONDS)) decode-heavy datagrams over ${Q_SECONDS}s -> $((qafter - qbefore)) dropped from the queue, SanzuCollectorReceiveDrops expression $qd > 0 in Prometheus; goflow2 healthy, no restart, no OOM kill"
echo "udp_loss: load after: $(uptime)"
