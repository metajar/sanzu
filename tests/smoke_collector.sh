#!/bin/sh
# Smoke test for kafka.yaml + collector.yaml (unit kafka+collector).
# Precondition: the stack of this worktree is up:
#   docker compose --env-file .env -f deploy/docker/kafka.yaml -f deploy/docker/collector.yaml up -d --wait
# Checks: topics flows-raw (24 partitions) and flows-dlq exist; records reach
# flows-raw within 30 s; every record has a non-empty key, constant per
# exporter, with >= 2 distinct keys; every value is a varint-delimited
# flowpb.FlowMessage whose sampler_address is a generator container IP (or a
# demo sFlow agent 192.0.2.1/2 when the full stack is up); each
# exporter has records with nonzero bytes and packets; goflow2 /metrics
# answers on the host.
# Quiet on success; prints the reason and exits non-zero on failure.
# Needs only docker (+ curl on the host); decoding runs in containers.
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
[ -f .env ] && { set -a; . ./.env; set +a; }
PROJECT=${COMPOSE_PROJECT_NAME:?COMPOSE_PROJECT_NAME not set (run setup-worktree)}
NET="${PROJECT}_default"
KCAT_IMAGE=edenhill/kcat:1.7.1
PY_IMAGE=python:3.13.18-alpine3.24
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

fail() { echo "smoke_collector: FAIL: $*" >&2; exit 1; }

pull_quiet() { # pull an image once, silently, so output stays quiet on success
	docker image inspect "$1" >/dev/null 2>&1 || docker pull -q "$1" >/dev/null || fail "cannot pull $1"
}

compose() {
	docker compose --env-file .env -f deploy/docker/kafka.yaml -f deploy/docker/collector.yaml "$@"
}
ktool() { # run a Kafka CLI tool inside the broker container with a small heap
	compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka "/opt/kafka/bin/$@"
}

# 1. Topics.
ktool kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic flows-raw >"$TMP/raw.txt" 2>&1 \
	|| fail "flows-raw missing: $(tail -1 "$TMP/raw.txt")"
n=$(grep -c 'Partition: ' "$TMP/raw.txt" || true)
[ "$n" -eq 24 ] || fail "flows-raw has $n partitions, want 24"
ktool kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic flows-dlq >"$TMP/dlq.txt" 2>&1 \
	|| fail "flows-dlq missing: $(tail -1 "$TMP/dlq.txt")"

# 2. Records arrive within 30 s.
total=0
i=0
while [ "$i" -lt 30 ]; do
	total=$(ktool kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flows-raw 2>/dev/null \
		| awk -F: '{s+=$3} END{print s+0}')
	[ "$total" -gt 0 ] && break
	sleep 1
	i=$((i + 1))
done
[ "$total" -gt 0 ] || fail "no records on flows-raw after 30 s"

# 3. Generator container IPs (one exporter per replica).
ips=""
for c in $(compose ps -q generator); do
	ips="$ips $(docker inspect -f "{{(index .NetworkSettings.Networks \"$NET\").IPAddress}}" "$c")"
done
set -- $ips
[ "$#" -ge 2 ] || fail "want >= 2 running generator containers, found $#: $ips"

pull_quiet "$KCAT_IMAGE"
pull_quiet "$PY_IMAGE"

# 4. Dump the last records of every partition as <keylen>:<key><vallen>:<value>
#    and decode them with a tiny protobuf parser.
docker run --rm --network "$NET" "$KCAT_IMAGE" -b kafka:9092 -C -t flows-raw \
	-o -50 -e -q -f '%K:%k%S:%s' >"$TMP/records.bin" 2>"$TMP/kcat.err" \
	|| fail "kcat failed: $(tail -3 "$TMP/kcat.err")"

cat >"$TMP/check.py" <<'PY'
import ipaddress, sys

data = open("/w/records.bin", "rb").read()
gen_ips = set(sys.argv[1:])
# Demo sFlow agents (deploy/docker/demo.yaml) when the full stack is up: allowed too.
gen_ips |= {"192.0.2.1", "192.0.2.2"}

def fail(msg):
    print("smoke_collector: FAIL: " + msg, file=sys.stderr)
    sys.exit(1)

def varint(b, i):
    v = s = 0
    while True:
        if i >= len(b):
            raise ValueError("truncated varint")
        c = b[i]; i += 1
        v |= (c & 0x7F) << s; s += 7
        if not c & 0x80:
            return v, i

def fields(b):
    i, out = 0, {}
    while i < len(b):
        tag, i = varint(b, i)
        num, wt = tag >> 3, tag & 7
        if wt == 0:
            v, i = varint(b, i)
        elif wt == 1:
            v, i = b[i:i + 8], i + 8
        elif wt == 2:
            n, i = varint(b, i)
            v, i = b[i:i + n], i + n
        elif wt == 5:
            v, i = b[i:i + 4], i + 4
        else:
            raise ValueError("wire type %d" % wt)
        if i > len(b):
            raise ValueError("truncated field %d" % num)
        out[num] = v
    return out

def chunk(i):  # "<len>:<bytes>"; kcat prints -1 for a null key/value
    j = data.index(b":", i)
    n = int(data[i:j])
    j += 1
    if n < 0:
        return b"", j
    return data[j:j + n], j + n

recs, i = [], 0
while i < len(data):
    k, i = chunk(i)
    v, i = chunk(i)
    recs.append((k, v))
if not recs:
    fail("consumed no records from flows-raw")

key_of, nonzero = {}, {}
for n, (k, v) in enumerate(recs):
    if not k:
        fail("record %d has an empty key" % n)
    try:
        ln, off = varint(v, 0)
        if ln != len(v) - off:
            fail("record %d: varint length %d != payload %d" % (n, ln, len(v) - off))
        f = fields(v[off:])
    except ValueError as e:
        fail("record %d: not a varint-delimited FlowMessage (%s)" % (n, e))
    sa = f.get(11, b"")
    if len(sa) not in (4, 16):
        fail("record %d: bad sampler_address %r" % (n, sa))
    ip = ipaddress.ip_address(sa)
    if ip.version == 6 and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    ip = str(ip)
    if ip not in gen_ips:
        fail("record %d: sampler_address %s is not a generator IP %s" % (n, ip, sorted(gen_ips)))
    nz = nonzero.setdefault(ip, [0, 0])
    nz[0] += 1 if f.get(9) else 0
    nz[1] += 1 if f.get(10) else 0
    if key_of.setdefault(ip, k) != k:
        fail("exporter %s has more than one key (%s, %s)" % (ip, key_of[ip].hex(), k.hex()))

# nflow-generator draws bytes/packets with rand.Intn, so a single record can
# be 0; require nonzero values per exporter, not per record.
for ip, (nb, np_) in nonzero.items():
    if not nb or not np_:
        fail("exporter %s: no record with nonzero bytes (%d) and packets (%d)" % (ip, nb, np_))

keys = set(key_of.values())
if len(keys) != len(key_of):
    fail("different exporters share a key: %r" % {a: k.hex() for a, k in key_of.items()})
if len(keys) < 2:
    fail("want >= 2 distinct keys, got %d (exporters %s)" % (len(keys), sorted(key_of)))
PY
docker run --rm -v "$TMP:/w:ro" "$PY_IMAGE" python3 -I /w/check.py "$@" || exit 1

# 5. goflow2 metrics on the host port.
curl -fsS --max-time 5 "http://localhost:${GOFLOW2_METRICS_PORT:-8080}/metrics" >"$TMP/metrics.txt" \
	|| fail "goflow2 /metrics not answering on localhost:${GOFLOW2_METRICS_PORT:-8080}"
grep -q '^goflow2_' "$TMP/metrics.txt" || fail "goflow2 /metrics has no goflow2_ series"
