#!/bin/sh
# Decode-DLQ test for the running Docker stack (`make up` first; `make test-insert-dlq` runs it
# after insert_dlq.sh). Ports and project name come from .env.
#
# For each delivery mode (SANZU_DELIVERY=exactly-once, then at-least-once) and each hot-path
# form (CONNECT_PIPELINE=native, then bloblang): Connect is recreated with them (and restored to
# the stack's own settings on exit), then
#  1. Produces to flows-raw partition 0, in one kcat call (one Connect batch): BEFORE good flows,
#     the malformed corpus, valid non-canonical flows, AFTER good flows. The malformed corpus:
#     the record that crashed Connect's hyperpb decoder (SIGSEGV, CHANGELOG "Fixed"), a record
#     hyperpb read past the end of, a truncated flow, text, and five FuzzFlow corpus records the
#     official protobuf runtime rejects. The valid ones are fixture flows in forms goflow2 does
#     not write and the official runtime accepts (unknown fields numbered 5000, 2^25 and
#     2^29-1, an unknown group, a non-minimal varint, overlong tags of 2, 3, 4, 5 and 10 bytes
#     on a known field, a 10-byte tag on an unknown field, on FlowEnvelope after the FlowMessage
#     and on a group's end, a non-minimal length of an unknown field and of the record itself):
#     they must be stored (hyperpb alone rejects field numbers from 2^22 on and 10-byte tags).
#  2. Within TIMEOUT s: every good and non-canonical flow is in sanzu.flows (exactly once under
#     exactly-once; at least once otherwise), so the partition goes on past the bad records;
#     flows-dlq got exactly the malformed corpus, each with the record's own bytes, header
#     sanzu_stage=decode, sanzu_source naming its offset and sanzu_error = the official
#     protobuf runtime's text; the sanzu-connect group committed past the records; Connect was
#     not restarted (start time and restart count unchanged); sanzu_protobuf_reencoded_total
#     grew by the valid flows re-encoded (reason overlong_varint and large_field_number; exactly
#     under exactly-once, at least otherwise).
#  3. Exactly-once: the claims resolved (no sanzu_sink_errors_total or
#     sanzu_sink_claims_lost_total since the records went in, no "claim is waiting" in Connect's
#     log), and the provenance audit over the window (clickhouse/audit/provenance.py --docker)
#     finds 0 duplicate rows and 0 unexplained missing offsets (the corpus is dead-lettered).
# Set MODES=exactly-once or FORMS=native for fewer runs. Needs no other producer on flows-raw
# partition 0 meanwhile.
# Quiet on success; non-zero with a reason on failure.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
ENV_FILE=${ENV_FILE:-$ROOT/.env}
TIMEOUT=${TIMEOUT:-90}
GOOD=${GOOD:-3}
FORMS=${FORMS:-native bloblang}
MODES=${MODES:-exactly-once at-least-once}
CONNECT_IMAGE=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
KCAT_IMAGE=${KCAT_IMAGE:-edenhill/kcat:1.7.1}
WANT_ERROR="unmarshalling protobuf message: 'sanzu.FlowEnvelope': proto: cannot parse invalid wire-format data"
# the record that crashed hyperpb v0.1.3 (decode and to_json), and one it read past the end of
CRASH=011801200f3204ac2000013a102a00145090729de0cf0f5728851ab178489ef9fca6f5fbf41c50d1c19ccaaaf6fc000affffffff0f97e4c19703b80607b80601b80603b80602c006da02c006d10aca060441bc0f45f0068094ebdc03f806eaeaa0f1e9cda2bf18800784c6dbc593c7a2bf18
OVERREAD=0118
# FuzzFlow corpus records (1, 9, 59, 93 and 201 bytes) the official runtime rejects
FUZZ="30 07dfd8808080808030 30c1303030303030303030373030303030303030303030303030303030303030303030303030303030303030303030303030303030303030303030 5c78301880302030322230303030303030303030303030303030303030303030303030303030303030303030a801a6a230b0069ee5f4c8bbc4308030f0309eada4e9413030303030303030303030303030303030303030303030303030 c701f830f1ebb6a9ede1a2bf30e030d7e6f8d38a883030ec30ca30043030303032023030320530303030303204303030303202303043253030303030cfefeea685f5308030a9dfded7ccd9a2bf302530303030f030ec96f1bbbee0a2bf3030303206303030303030d830ffffffffffffffffff01320130253030303030ffffffffffffffffff012530303030313030303030303030303030b2b2b2b2b2c830303030303030303030303030303030303030303030303030303030303030303030303030303030303030"
N_X=15 # valid non-canonical flows
X_OVERLONG=10 # of them, with an overlong tag or length (sanzu_protobuf_reencoded_total)
X_LARGE=2     # with a field numbered 2^18 or more and no overlong tag or length

tmp=$(mktemp -d)
fail() { echo "decode_dlq: FAIL${form:+ ($form${mode:+ $mode})}: $*" >&2; [ -s "$tmp/out" ] && tail -20 "$tmp/out" >&2; exit 1; }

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
# end offset of flows-raw / flows-dlq partition 0
end0() { kafka "kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $1 --partitions 0" | awk -F: '{print $3 + 0}'; }
dlq_total() { kafka "kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flows-dlq" | awk -F: '{s += $3} END {print s + 0}'; }
committed0() {
  kafka "kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group sanzu-connect" |
    awk '$2 == "flows-raw" && $3 == 0 && $4 ~ /^[0-9]+$/ {print $4}'
}
started() { docker inspect -f '{{.State.StartedAt}} {{.RestartCount}}' "$(compose ps -q connect)"; }
ready() { [ "$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:$CONNECT_PORT/ready")" = 200 ]; }
waitfor() { # waitfor DESC CMD...: retry CMD until it succeeds or TIMEOUT passes
  _d=$1; shift; _s=$(date +%s)
  until "$@"; do
    [ $(( $(date +%s) - _s )) -lt "$TIMEOUT" ] || fail "$_d (after ${TIMEOUT}s)"
    sleep 2
  done
}
recreate() { # recreate [FORM MODE]: Connect with CONNECT_PIPELINE=FORM and SANZU_DELIVERY=MODE, or the stack's own settings
  if [ -n "${1:-}" ]; then
    (CONNECT_PIPELINE=$1 SANZU_DELIVERY=$2 && export CONNECT_PIPELINE SANZU_DELIVERY &&
      compose up -d --no-deps --wait connect) >"$tmp/out" 2>&1
  else
    compose up -d --no-deps --wait connect >"$tmp/out" 2>&1
  fi
}
restore=0
cleanup() {
  [ "$restore" = 0 ] || recreate || echo "decode_dlq: could not restore Connect: make up" >&2
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

ready || fail "connect /ready on port $CONNECT_PORT failed (is the stack up? make up)"

# good flows from flow_v4.json, src_port 4242, dst_port 40000+i, second T+i: $tmp/bin/<prefix>-i.bin
mkdir -p "$tmp/work/tests/fixtures" "$tmp/bin"
cp -R connect/proto "$tmp/work/proto"
cp connect/tests/fixtures/gen.yaml "$tmp/work/tests/fixtures/"
encode() { # encode PREFIX T COUNT
  rm -f "$tmp"/work/tests/fixtures/*.json "$tmp"/work/tests/fixtures/*.bin
  python3 - "$tmp/work/tests/fixtures" "$@" <<'PY' || fail "writing fixtures"
import json, sys
out, prefix, t, n = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
base = json.load(open("connect/tests/fixtures/flow_v4.json"))
for i in range(n):
    f = dict(base)
    s = t + i
    f["time_received_ns"] = str(s * 10**9 + 1)
    f["time_flow_start_ns"] = str((s - 10) * 10**9)
    f["time_flow_end_ns"] = str(s * 10**9)
    f["src_port"] = 4242
    f["dst_port"] = 40000 + i
    json.dump(f, open(f"{out}/{prefix}-{i:03d}.json", "w"))
PY
  docker run --rm --user "$(id -u):$(id -g)" -v "$tmp/work:/connect" "$CONNECT_IMAGE" \
    run /connect/tests/fixtures/gen.yaml >"$tmp/out" 2>&1 || fail "encoding fixtures"
  cp "$tmp"/work/tests/fixtures/*.bin "$tmp/bin/"
}
# metric NAME: the sum of Connect's NAME series (0 if none)
metric() {
  curl -s "http://localhost:$CONNECT_PORT/metrics" | awk -v n="$1" '$1 == n || index($1, n "{") == 1 {s += $NF} END {print s + 0}'
}
# reencoded REASON: sanzu_protobuf_reencoded_total{reason=REASON}, summed over Connect's series
reencoded() {
  curl -s "http://localhost:$CONNECT_PORT/metrics" |
    awk -v n="sanzu_protobuf_reencoded_total{" -v r="reason=\"$1\"" 'index($1, n) == 1 && index($1, r) {s += $NF} END {print s + 0}'
}
# rows T N: stored test flows in seconds [T, T+N)
rows() {
  q "SELECT count() FROM sanzu.flows WHERE time_received >= toDateTime($1) AND time_received < toDateTime($1 + $2)
     AND exporter_address = toIPv6('::ffff:192.168.1.1') AND src_port = 4242 AND dst_port BETWEEN 40000 AND 40999"
}

shift_s=0 # each run gets its own seconds
for mode in $MODES; do
for form in $FORMS; do
  # Connect with this form and delivery mode
  restore=1
  recreate "$form" "$mode" || fail "recreating connect with CONNECT_PIPELINE=$form SANZU_DELIVERY=$mode"
  waitfor "connect not ready" ready
  for v in CONNECT_PIPELINE=$form SANZU_DELIVERY=$mode; do
    got=$(docker exec "$(compose ps -q connect)" printenv "${v%%=*}" 2>/dev/null || true)
    [ "$got" = "${v#*=}" ] || fail "connect runs with ${v%%=*}=$got, want ${v#*=}"
  done
  start=$(started)
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  sink_errors=$(metric sanzu_sink_errors_total)
  reencoded_o=$(reencoded overlong_varint)
  reencoded_l=$(reencoded large_field_number)
  claims_lost=$(metric sanzu_sink_claims_lost_total)

  # 1. records (B before, X non-canonical valid, A after: seconds T.., T+100.., T+200..)
  T=$(( $(date +%s) + shift_s ))
  rm -f "$tmp"/bin/*
  encode b "$T" "$GOOD"
  encode a "$((T + 200))" "$GOOD"
  encode x "$((T + 100))" "$N_X"
  python3 - "$tmp/bin" "$CRASH" "$OVERREAD" "$FUZZ" "$N_X" <<'PY' || fail "writing the corpus"
import os, sys
d, crash, overread = sys.argv[1], bytes.fromhex(sys.argv[2]), bytes.fromhex(sys.argv[3])
fuzz, n_x = [bytes.fromhex(h) for h in sys.argv[4].split()], int(sys.argv[5])
def varint(n):
    b = b""
    while n >= 0x80:
        b += bytes([n & 0x7F | 0x80]); n >>= 7
    return b + bytes([n])
def body(p):  # the FlowMessage of a <varint length><FlowMessage> fixture
    raw = open(p, "rb").read()
    i = 0
    while raw[i] & 0x80:
        i += 1
    return raw[i + 1:]
good = open(f"{d}/b-000.bin", "rb").read()
corpus = [crash, overread, good[:-2], b"this is not a goflow2 record"] + fuzz
for i, c in enumerate(corpus):
    open(f"{d}/m-{i:03d}.bin", "wb").write(c)
def tag(num, wt):
    return varint(num << 3 | wt)
def pad(n, k):  # n as a varint of k bytes (non-minimal: redundant 0x80 groups, then 0x00)
    b = b""
    for i in range(k):
        b += bytes([n & 0x7F | (0x80 if i < k - 1 else 0)]); n >>= 7
    assert n == 0
    return b
def otag(num, wt, k):
    return pad(num << 3 | wt, k)
# valid, not as goflow2 writes them (the official runtime accepts each; unknown fields are
# discarded), as (bytes appended to the FlowMessage, bytes of the record's length prefix (0:
# minimal), bytes after the FlowMessage, at FlowEnvelope's level): an unknown field 5000
# (varint 7); field 9 (bytes, a uint64) re-sent as a non-minimal 3-byte varint (the last value
# wins); unknown fields 2^25 (varint) and 2^29-1 (fixed64), which hyperpb rejects; an unknown
# group 1000 holding a varint field; then the ones with an overlong tag or length
# (X_OVERLONG): field 9 re-sent with a 2-, 3-, 4-, 5- and 10-byte tag (hyperpb rejects 10); an
# unknown field 2 with a 10-byte tag; an unknown bytes field 2 with a 3-byte length; group
# 1000 with a 10-byte end tag; the record's length prefix in 5 bytes; an unknown FlowEnvelope
# field 2 with a 10-byte tag after the FlowMessage.
cases = [(tag(5000, 0) + b"\x07", 0, b""), (b"\x48\x81\x80\x00", 0, b""), (tag(1 << 25, 0) + b"\x07", 0, b""),
         (tag((1 << 29) - 1, 1) + bytes(8), 0, b""), (tag(1000, 3) + tag(1, 0) + b"\x01" + tag(1000, 4), 0, b"")]
cases += [(otag(9, 0, k) + b"\x01", 0, b"") for k in (2, 3, 4, 5, 10)]
cases += [(otag(2, 0, 10) + b"\x07", 0, b""), (tag(2, 2) + pad(2, 3) + b"xy", 0, b""),
          (tag(1000, 3) + tag(1, 0) + b"\x01" + otag(1000, 4, 10), 0, b""),
          (b"", 5, b""), (b"", 0, otag(2, 0, 10) + b"\x07")]
assert len(cases) == n_x
for i, (extra, k, after) in enumerate(cases):
    m = body(f"{d}/x-{i:03d}.bin") + extra
    open(f"{d}/x-{i:03d}.bin", "wb").write(pad(len(m), max(k, len(varint(len(m))))) + m + after)
PY
  files=""
  for p in b m x a; do for f in "$tmp"/bin/"$p"-*.bin; do files="$files /w/$(basename "$f")"; done; done
  raw_from=$(end0 flows-raw)
  dlq_all=$(dlq_total)
  # shellcheck disable=SC2086
  docker run --rm --network "$NET" -v "$tmp/bin:/w:ro" "$KCAT_IMAGE" \
    -b kafka:9092 -t flows-raw -p 0 -P $files >"$tmp/out" 2>&1 || fail "kcat produce to flows-raw"
  raw_to=$(end0 flows-raw)
  n_corpus=$(ls "$tmp"/bin/m-*.bin | wc -l)
  [ $((raw_to - raw_from)) -eq $((2 * GOOD + n_corpus + N_X)) ] ||
    fail "flows-raw partition 0 grew by $((raw_to - raw_from)), want $((2 * GOOD + n_corpus + N_X)) (another producer on partition 0?)"

  # 2. assertions
  n_good=$((2 * GOOD + N_X))
  all_stored() { [ "$(rows "$T" 300)" -ge "$n_good" ]; }
  waitfor "only $(rows "$T" 300)/$n_good good and non-canonical flows stored" all_stored
  dlq_grew() { [ "$(dlq_total)" -ge $((dlq_all + n_corpus)) ]; }
  waitfor "flows-dlq has $(($(dlq_total) - dlq_all))/$n_corpus new records" dlq_grew
  past() { c=$(committed0); [ -n "$c" ] && [ "$c" -ge "$raw_to" ]; }
  waitfor "sanzu-connect has not committed past the records on partition 0" past
  sleep 3 # a late duplicate would land now
  n=$(rows "$T" 300)
  if [ "$mode" = exactly-once ]; then
    [ "$n" -eq "$n_good" ] || fail "$n rows stored, want exactly $n_good"
  fi
  for s in 0 100 200; do
    want=$GOOD; [ "$s" = 100 ] && want=$N_X
    got=$(rows $((T + s)) 100)
    if [ "$mode" = exactly-once ]; then [ "$got" -eq "$want" ]; else [ "$got" -ge "$want" ]; fi ||
      fail "rows of second T+$s: $got, want $want"
  done
  n=$(dlq_total)
  [ "$n" -eq $((dlq_all + n_corpus)) ] || fail "flows-dlq grew by $((n - dlq_all)), want $n_corpus"
  # the new records of flows-dlq (the corpus is dead-lettered to the partition of its key: read all)
  docker run --rm --network "$NET" "$KCAT_IMAGE" -b kafka:9092 -t flows-dlq -C -e -q \
    -o "-$n_corpus" -f '%p %o %S %h\n%s\n' >"$tmp/dlq" 2>"$tmp/out" || fail "reading flows-dlq"
  python3 - "$tmp/dlq" "$tmp/bin" "$raw_from" "$WANT_ERROR" <<'PY' >"$tmp/out" 2>&1 || fail "flows-dlq records"
import glob, os, sys
path, bins, raw_from, want_err = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
data = open(path, "rb").read()
recs, i = [], 0
while i < len(data):
    j = data.index(b"\n", i)
    part, off, size, hdr = data[i:j].decode("utf-8", "replace").split(" ", 3)
    size = int(size)
    payload = data[j + 1:j + 1 + size]
    i = j + 1 + size + 1
    h = dict(kv.split("=", 1) for kv in hdr.split(",") if "=" in kv) if hdr else {}
    recs.append((payload, h))
names = sorted(os.path.basename(p) for p in glob.glob(f"{bins}/*.bin"))
order = [n for p in "bmxa" for n in names if n.startswith(p + "-")]
corpus = {n: open(f"{bins}/{n}", "rb").read() for n in order if n.startswith("m-")}
offset = {n: raw_from + k for k, n in enumerate(order)}
by_source = {}
for payload, h in recs:
    by_source.setdefault(h.get("sanzu_source", ""), []).append((payload, h))
bad = 0
for n, raw in corpus.items():
    src = f"flows-raw:0:{offset[n]}"
    got = by_source.get(src, [])
    if len(got) != 1:
        print(f"{n}: {len(got)} flows-dlq records with sanzu_source {src}, want 1"); bad += 1; continue
    payload, h = got[0]
    if payload != raw:
        print(f"{n}: payload {payload.hex()} != record {raw.hex()}"); bad += 1
    if h.get("sanzu_stage") != "decode":
        print(f"{n}: sanzu_stage {h.get('sanzu_stage')!r}"); bad += 1
    if h.get("sanzu_error") != want_err:
        print(f"{n}: sanzu_error {h.get('sanzu_error')!r}"); bad += 1
sys.exit(1 if bad else 0)
PY
  grew() { # REASON BEFORE WANT
    d=$(($(reencoded "$1") - $2))
    if [ "$mode" = exactly-once ]; then [ "$d" -eq "$3" ]; else [ "$d" -ge "$3" ]; fi ||
      fail "sanzu_protobuf_reencoded_total{reason=\"$1\"} grew by $d, want $3"
  }
  grew overlong_varint "$reencoded_o" "$X_OVERLONG"
  grew large_field_number "$reencoded_l" "$X_LARGE"
  [ "$(started)" = "$start" ] || fail "connect restarted ($start -> $(started))"
  ready || fail "connect not ready after the corpus"
  [ "$mode" = exactly-once ] || { shift_s=$((shift_s + 1000)); continue; }

  # 3. exactly-once: the claims resolved; provenance audit of the window: 0 duplicates, 0
  # unexplained missing offsets
  [ "$(metric sanzu_sink_errors_total)" = "$sink_errors" ] ||
    fail "sanzu_sink_errors_total went from $sink_errors to $(metric sanzu_sink_errors_total)"
  [ "$(metric sanzu_sink_claims_lost_total)" = "$claims_lost" ] ||
    fail "sanzu_sink_claims_lost_total went from $claims_lost to $(metric sanzu_sink_claims_lost_total)"
  docker logs --since "$since" "$(compose ps -q connect)" >"$tmp/log" 2>&1 || true
  ! grep -q "claim is waiting" "$tmp/log" || { grep "claim is waiting" "$tmp/log" | head -3 >"$tmp/out"; fail "a claim waited"; }
  python3 clickhouse/audit/provenance.py --docker --json --from "$((T - 5))" --to "$((T + 300))" \
    >"$tmp/audit" 2>"$tmp/out" || { cat "$tmp/audit" >>"$tmp/out"; fail "provenance audit failed"; }
  python3 - "$tmp/audit" "$n_corpus" <<'PY' >"$tmp/out" 2>&1 || fail "provenance audit"
import json, sys
t = json.load(open(sys.argv[1]))["totals"]
print(t)
# other dead letters of the window (live traffic) may add to the corpus
ok = t["duplicate_rows"] == 0 and t["unexplained"] == 0 and (t["dead_lettered"] or 0) >= int(sys.argv[2])
sys.exit(0 if ok else 1)
PY
  shift_s=$((shift_s + 1000))
done
done
exit 0
