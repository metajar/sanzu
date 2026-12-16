#!/bin/sh
# DLQ replay test for the running Docker stack (`make up` first; `make test-dlq-replay`
# does both). Ports and project name come from .env. Every replay uses --from=<test start>
# and its own groups, so DLQ records of other tests are skipped.
#
#  1. constraint dlq_replay_reject (src_port != 31338) on sanzu.flows_local; GOOD good and
#     BAD bad flows to flows-raw; D valid records and one garbage record straight into
#     flows-dlq as decode failures (a since-fixed decode bug, and one not fixed).
#  2. dry run: BAD insert:469 + D+1 decode, nothing written, no group.
#  3. replay insert:469 with the constraint still there: each row back to flows-dlq once,
#     the run ends, nothing stored.
#  4. drop the constraint. Same group again: the BAD rows are stored. Then everything with
#     a second group: D rows stored, the garbage back in flows-dlq once, tagged with the run.
#  5. both groups again: nothing but the still-broken garbage is replayed.
#  6. insert:469 with a fresh group (originals and re-DLQ'd copies): every INSERT is
#     deduplicated by its token, in sanzu.flows and in the rollup. This proves the
#     best-effort net only: within ClickHouse's dedup window, on the single-shard Docker
#     cluster. The guarantee itself is once per group (steps 4 and 5).
#  7. a record as 0.1.0 wrote it (sanzu_error only) is skipped unless --include-legacy (it
#     cannot say whether its input was batched); one from a batched input is skipped unless
#     --include-batched. 7b: a 0.1.0 record re-DLQ'd by an --include-legacy run stays legacy.
#  8. ClickHouse down: the run waits (longer than --idle) and stores the row once it is
#     back; nothing is acked or sent to flows-dlq meanwhile.
# After each step: GOOD, BAD and D rows each exactly as often as expected.
# Quiet on success (VERBOSE=1 shows the replay output); non-zero with a reason on failure.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
ENV_FILE=${ENV_FILE:-$ROOT/.env}
TIMEOUT=${TIMEOUT:-90}
GOOD=${GOOD:-3}
BAD=${BAD:-3}
D=${D:-2}
IDLE=${IDLE:-8}
CONNECT_IMAGE=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
KCAT_IMAGE=${KCAT_IMAGE:-edenhill/kcat:1.7.1}

tmp=$(mktemp -d)
fail() { echo "dlq_replay: FAIL: $*" >&2; [ -s "$tmp/out" ] && tail -30 "$tmp/out" >&2; exit 1; }

envget() { # envget NAME DEFAULT
  _v=""
  [ -f "$ENV_FILE" ] && _v=$(sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1)
  echo "${_v:-$2}"
}
CH_PORT=$(envget CLICKHOUSE_HTTP_PORT 8123)
CONNECT_PORT=$(envget CONNECT_HTTP_PORT 4195)
NET=$(envget COMPOSE_PROJECT_NAME docker)_default
if [ -f "$ENV_FILE" ]; then
  compose() { docker compose --env-file "$ENV_FILE" -f "$ROOT/deploy/docker/compose.yaml" "$@"; }
else
  compose() { docker compose -f "$ROOT/deploy/docker/compose.yaml" "$@"; }
fi
q() { curl -sS --fail-with-body --data-binary "$1" "http://localhost:$CH_PORT/"; }
kafka() { compose exec -T kafka sh -c "KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/$*" 2>/dev/null; }
dlq_count() { kafka "kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flows-dlq" | awk -F: '{s += $3} END {print s + 0}'; }
kcat() { docker run --rm -i --network "$NET" -v "$tmp/bin:/w:ro" "$KCAT_IMAGE" -b kafka:9092 "$@"; }
cleanup() {
  compose start clickhouse-01 >/dev/null 2>&1 || true
  q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT IF EXISTS dlq_replay_reject" >/dev/null 2>&1 || true
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

# 0. No stack needed (INTERRUPT_ONLY=1 runs only this): what replay.sh says on stderr when a run
#    does not finish, in exactly-once mode and not in a dry run. A fake Connect prints two
#    sanzu_recv lines with the hour of an insert record, then waits; the run is terminated.
fake="$tmp/fake-connect"
cat >"$fake" <<'FAKE'
#!/bin/sh
case "$1" in
  blobl) cat >/dev/null; case "$2" in *re_match*) echo true ;; *) echo 1700000000000 ;; esac ;;
  run)
    echo 'level=warning msg="sanzu_recv 2026-12-01T11"'
    echo 'level=warning msg="sanzu_recv 2026-12-01T10"'
    echo 'level=warning msg="sanzu_recv 2026-12-01T11"'
    echo 'level=warning msg="sanzu_recv "'
    sleep 60 ;;
esac
FAKE
chmod +x "$fake"
unfinished() { # unfinished DELIVERY ARGS...: run replay.sh, terminate it after 3 s; stdout $tmp/o, stderr $tmp/e, status $tmp/rc
  _d=$1; shift
  REPLAY_CONNECT_BIN="$fake" SANZU_DELIVERY="$_d" sh connect/dlq/replay.sh "$@" >"$tmp/o" 2>"$tmp/e" &
  _p=$!
  sleep 3
  kill -TERM "$_p" 2>/dev/null || true
  _rc=0; wait "$_p" || _rc=$?
  echo "$_rc" >"$tmp/rc"
}
unfinished exactly-once --idle 100
[ "$(cat "$tmp/rc")" = 130 ] || fail "interrupt: exit status $(cat "$tmp/rc"), want 130"
for want in "interrupted; run again to resume" "if an earlier run was interrupted, check the rollups" \
  "this run did not finish" "clickhouse/verify_rollups.sh" "docs/dlq-replay.md" "  2026-12-01 10:00" "  2026-12-01 11:00"; do
  grep -qF -e "$want" "$tmp/e" || { cp "$tmp/e" "$tmp/out"; fail "interrupt: stderr lacks '$want'"; }
done
[ "$(grep -c '^  2026-12-01 11:00' "$tmp/e")" = 1 ] || fail "interrupt: an hour is listed twice"
grep -qi "rollups" "$tmp/o" && { cp "$tmp/o" "$tmp/out"; fail "interrupt: stdout changed (mentions rollups)"; }
unfinished exactly-once --dry-run --idle 100
if grep -q "this run did not finish\|earlier run was interrupted" "$tmp/e"; then cp "$tmp/e" "$tmp/out"; fail "interrupt: a dry run says to check the rollups"; fi
unfinished at-least-once --idle 100
if grep -q "this run did not finish\|earlier run was interrupted" "$tmp/e"; then cp "$tmp/e" "$tmp/out"; fail "interrupt: at-least-once mode says to check the rollups"; fi
[ -z "${INTERRUPT_ONLY:-}" ] || { echo "dlq_replay: interrupt messages ok"; exit 0; }

code=$(curl -s -o /dev/null -w '%{http_code}' "http://localhost:$CONNECT_PORT/ready") || true
[ "$code" = "200" ] || fail "connect /ready on port $CONNECT_PORT returned '$code' (is the stack up? make up)"

# encode PREFIX T COUNT SRC_PORT -> $tmp/bin/PREFIX-*.bin (as in tests/insert_dlq.sh)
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
    f["dst_port"] = 41000 + i
    json.dump(f, open(f"{out}/{prefix}-{i}.json", "w"))
PY
  docker run --rm --user "$(id -u):$(id -g)" -v "$tmp/work:/connect" "$CONNECT_IMAGE" \
    run /connect/tests/fixtures/gen.yaml >"$tmp/out" 2>&1 || fail "encoding fixtures"
  cp "$tmp"/work/tests/fixtures/*.bin "$tmp/bin/"
}
files() { for b in "$tmp"/bin/"$1"-*.bin; do printf ' /w/%s' "$(basename "$b")"; done; }
# rows TABLE PORT T N: flows of the test in seconds [T, T+N); the rollup is per minute
rows() {
  if [ "$1" = flows ]; then
    q "SELECT count() FROM sanzu.flows WHERE time_received >= toDateTime($3) AND time_received < toDateTime($3 + $4)
       AND exporter_address = toIPv6('::ffff:192.168.1.1') AND src_port = $2 AND dst_port BETWEEN 41000 AND 41999"
  else
    q "SELECT sum(flow_count) FROM sanzu.flows_1m WHERE time_received >= toStartOfMinute(toDateTime($3))
       AND time_received <= toDateTime($3 + $4) AND exporter_address = toIPv6('::ffff:192.168.1.1')"
  fi
}
# stored GOOD BAD D STEP: exact row counts
stored() {
  _g=$(rows flows 443 "$T" 100); _b=$(rows flows 31338 "$T_BAD" 100); _d=$(rows flows 444 "$T_D" 100)
  [ "$_g $_b $_d" = "$1 $2 $3" ] || fail "$4: stored good/bad/decode rows $_g/$_b/$_d, want $1/$2/$3"
}
waitfor() { # waitfor DESC CMD...: retry CMD until it succeeds or TIMEOUT passes
  _d=$1; shift; _s=$(date +%s)
  until "$@"; do
    [ $(( $(date +%s) - _s )) -lt "$TIMEOUT" ] || fail "$_d (after ${TIMEOUT}s)"
    sleep 2
  done
}
# replay ARGS...: output in $tmp/out
replay() {
  timeout 180 make -s dlq-replay ARGS="--from $START --idle $IDLE $*" >"$tmp/out" 2>&1 || fail "replay $* exited $?"
  [ -z "${VERBOSE:-}" ] || cat "$tmp/out"
}
# expect KEY=N... on the summary line of the last replay
expect() {
  _step=$1; shift
  _sum=$(grep '^total=' "$tmp/out") || fail "$_step: no summary line"
  for kv in "$@"; do
    case " $_sum " in *" $kv "*) ;; *) fail "$_step: want $kv, got: $_sum" ;; esac
  done
}

# Everything dead-lettered from here on is this test's. Rows of a run live in their own
# time ranges (the rollup check sums by minute: keep the ranges minutes apart).
START=$(date +%s)
T=$((START - 3000))
T_BAD=$((START - 2400))
T_D=$((START - 1800))
G=dlq-test-$START

# 1. inject
q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu ADD CONSTRAINT dlq_replay_reject CHECK src_port != 31338" \
  >"$tmp/out" 2>&1 || fail "adding constraint dlq_replay_reject"
encode good "$T" "$GOOD" 443
encode bad "$T_BAD" "$BAD" 31338
encode dec "$T_D" "$D" 444
printf 'not a flow record' >"$tmp/bin/junk-0.bin"
dlq_before=$(dlq_count)
# shellcheck disable=SC2046
kcat -t flows-raw -P $(files good) $(files bad) >"$tmp/out" 2>&1 || fail "producing to flows-raw"
# shellcheck disable=SC2046
kcat -t flows-dlq -P -H sanzu_stage=decode -H "sanzu_error=failed to decode: test bug, since fixed" \
  -H sanzu_input_batch=1 $(files dec) $(files junk) >"$tmp/out" 2>&1 || fail "producing to flows-dlq"
injected() { [ "$(rows flows 443 "$T" 100)" -ge "$GOOD" ] && [ "$(dlq_count)" -ge $((dlq_before + BAD + D + 1)) ]; }
waitfor "good flows not stored or rejected ones not in flows-dlq" injected
[ "$(dlq_count)" -eq $((dlq_before + BAD + D + 1)) ] || fail "flows-dlq got more records than injected"
stored "$GOOD" 0 0 inject
# the (kafka_partition, kafka_offset) each rejected row carries in its flows-dlq record: its ORIGINAL flows-raw
# position. A replay must store the row under exactly this pair, not under the position of the DLQ record.
kcat -t flows-dlq -C -e -q -o "s@$((START * 1000))" -f '%s\n' 2>/dev/null |
  python3 -c '
import json, sys
for line in sys.stdin.buffer:  # the topic also holds binary records (the garbage ones)
    try:
        r = json.loads(line)
    except ValueError:
        continue
    if r.get("src_port") == 31338 and "kafka_offset" in r:
        print(r["kafka_partition"], r["kafka_offset"])' | sort >"$tmp/want_pairs"
[ "$(wc -l <"$tmp/want_pairs")" -eq "$BAD" ] || fail "inject: found $(wc -l <"$tmp/want_pairs") rejected rows with their original kafka_partition/kafka_offset in flows-dlq, want $BAD"

# 2. dry run
groups() { kafka "kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list" | sort; }
n=$(dlq_count)
groups >"$tmp/groups" || fail "listing groups"
replay --dry-run --samples 20
expect "dry run" "replayed=$((BAD + D + 1))" redlq=0
grep -Eq "^  replayed +insert:469 +$BAD\$" "$tmp/out" || fail "dry run: want $BAD insert:469"
grep -Eq "^  replayed +decode: +$((D + 1))\$" "$tmp/out" || fail "dry run: want $((D + 1)) decode"
[ "$(grep -c '^sample .*Code: 469.*"payload":"{' "$tmp/out")" -eq "$BAD" ] || fail "dry run: want $BAD insert samples with error and row"
[ "$(dlq_count)" -eq "$n" ] || fail "dry run wrote to flows-dlq"
groups >"$tmp/groups2" || fail "listing groups"
cmp -s "$tmp/groups" "$tmp/groups2" || fail "dry run created a consumer group: $(diff "$tmp/groups" "$tmp/groups2")"
stored "$GOOD" 0 0 "dry run"

# 3. cause not fixed
replay --group "$G-ins" --class insert:469
expect "unfixed" replayed=0 "redlq=$BAD" skipped_own_run=1
[ "$(dlq_count)" -eq $((n + BAD)) ] || fail "unfixed: flows-dlq grew by $(($(dlq_count) - n)), want $BAD"
stored "$GOOD" 0 0 unfixed
# The rollup has no ports: rows of an earlier run (its ranges are START-relative) can share
# these minutes, so the rollup checks below count from here.
rollup0=$(rows flows_1m 31338 "$T_BAD" 100)

# 4. cause fixed
q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT dlq_replay_reject" >"$tmp/out" 2>&1 ||
  fail "dropping constraint dlq_replay_reject"
replay --group "$G-ins" --class insert:469
expect "fixed, same group" "replayed=$BAD" redlq=0
stored "$GOOD" "$BAD" 0 "fixed, same group"
# every replayed row is in raw under its ORIGINAL flows-raw position (a replay that used the DLQ record's own
# partition/offset would store it under another pair, or skip it as already stored)
q "SELECT kafka_partition, kafka_offset FROM sanzu.flows WHERE src_port = 31338 AND exporter_address = toIPv6('::ffff:192.168.1.1')
   AND time_received >= toDateTime($T_BAD) AND time_received < toDateTime($T_BAD + 100) ORDER BY 1, 2 FORMAT TSV" |
  tr '\t' ' ' | sort >"$tmp/got_pairs" || fail "reading the replayed rows' provenance"
cmp -s "$tmp/want_pairs" "$tmp/got_pairs" ||
  fail "replayed rows are stored under other kafka_partition/kafka_offset than their flows-raw originals: want [$(tr '\n' ',' <"$tmp/want_pairs")] got [$(tr '\n' ',' <"$tmp/got_pairs")]"
n=$(dlq_count)
# originals + copies of the BAD rows again (same tokens: no duplicates), D + the garbage
replay --group "$G-all"
expect "fixed, all" "replayed=$((2 * BAD + D + 1))" redlq=0
decoded() { [ "$(rows flows 444 "$T_D" 100)" -ge "$D" ] && [ "$(dlq_count)" -ge $((n + 1)) ]; }
waitfor "replayed decode records not stored, or the garbage not back in flows-dlq" decoded
sleep 3 # let a late duplicate land before the exact checks
stored "$GOOD" "$BAD" "$D" "fixed, all"
[ "$(dlq_count)" -eq $((n + 1)) ] || fail "fixed: flows-dlq grew by $(($(dlq_count) - n)), want 1 (the garbage)"
kcat -t flows-dlq -C -e -q -o -1 -f '%h|%s\n' >"$tmp/out" 2>&1 || fail "reading flows-dlq"
grep -q 'sanzu_stage=decode.*sanzu_replay_run=.*sanzu_replay_of=flows-dlq:0:[0-9].*|not a flow record' "$tmp/out" ||
  grep -q 'sanzu_replay_run=.*not a flow record' "$tmp/out" || fail "garbage record lacks sanzu_replay_run/of"

# 5. second replay with the same groups
replay --group "$G-ins" --class insert:469
expect "second insert replay" replayed=0 redlq=0
replay --group "$G-all"
expect "second full replay" replayed=1 redlq=0 # the garbage, still broken
grep -q '"action":"replayed","class":"decode:"' "$tmp/out" || fail "second full replay: not the garbage"
sleep 5
stored "$GOOD" "$BAD" "$D" "second replay"

# 6. best-effort token (in window, single shard): a fresh group inserts every record again
rollup_bad=$(($(rows flows_1m 31338 "$T_BAD" 100) - rollup0))
[ "$rollup_bad" -eq "$BAD" ] || fail "rollup holds $rollup_bad of the replayed rows, want $BAD"
replay --group "$G-again" --class insert:469
expect "fresh group" "replayed=$((2 * BAD))" redlq=0
stored "$GOOD" "$BAD" "$D" "fresh group"
n=$(($(rows flows_1m 31338 "$T_BAD" 100) - rollup0))
[ "$n" -eq "$BAD" ] || fail "fresh group: rollup counts $n rows, want $BAD (materialized view not deduplicated)"

# 7. 0.1.0 and batched records, made from stored rows
START=$(date +%s)
T_ROW=$((START - 1200))
row() { # row DST_PORT: JSON of a good row as a new flow (src_port 445)
  # the filter sits in a subquery: outside, the column names mean the replaced values
  # no provenance (65535 / max offset): a 0.1.0 record never had a flows-raw position, and a copy of the stored
  # row's own pair would be an identity that is already in raw
  q "SELECT * REPLACE (445 AS src_port, $1 AS dst_port, toDateTime($T_ROW) AS time_received,
                       65535 AS kafka_partition, toUInt64('18446744073709551615') AS kafka_offset)
     FROM (SELECT * FROM sanzu.flows WHERE src_port = 443 AND time_received >= toDateTime($T)
           AND time_received < toDateTime($T + 100) LIMIT 1)
     SETTINGS output_format_json_quote_64bit_integers = 0 FORMAT JSONEachRow"
}
row 41000 >"$tmp/bin/old-0.json" || fail "reading a stored row"
row 41001 >"$tmp/bin/bat-0.json" || fail "reading a stored row"
[ -s "$tmp/bin/old-0.json" ] && [ -s "$tmp/bin/bat-0.json" ] || fail "no stored row to copy"
err="HTTP request returned unexpected response code (500): Code: 469. DB::Exception: test"
kcat -t flows-dlq -P -H "sanzu_error=$err" /w/old-0.json >"$tmp/out" 2>&1 || fail "producing a 0.1.0 record"
kcat -t flows-dlq -P -H "sanzu_error=$err" -H sanzu_stage=insert -H sanzu_input_batch=2000 /w/bat-0.json \
  >"$tmp/out" 2>&1 || fail "producing a batched record"
replay --group "$G-def"
expect "0.1.0 + batched, defaults" replayed=0 skipped_legacy=1 skipped_batched=1 redlq=0
n=$(rows flows 445 "$T_ROW" 1)
[ "$n" -eq 0 ] || fail "defaults: $n rows stored, want 0 (0.1.0 and batched records are skipped)"
replay --group "$G-old" --include-legacy
expect "include-legacy" replayed=1 skipped_legacy=0 skipped_batched=1 redlq=0
n=$(rows flows 445 "$T_ROW" 1)
[ "$n" -eq 1 ] || fail "include-legacy: $n rows stored, want 1"
replay --group "$G-bat" --include-batched
expect "include-batched" replayed=1 skipped_legacy=1 skipped_batched=0
n=$(rows flows 445 "$T_ROW" 1)
[ "$n" -eq 2 ] || fail "include-batched: $n rows stored, want 2 (one each)"

# 7b. a 0.1.0 record replayed with --include-legacy while the cause is unfixed: its redlq copy
# must stay legacy (no sanzu_stage / sanzu_input_batch), so a default run skips it.
q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu ADD CONSTRAINT dlq_replay_reject CHECK dst_port != 41003" \
  >"$tmp/out" 2>&1 || fail "adding constraint for step 7b"
row 41003 >"$tmp/bin/leg-0.json" || fail "reading a stored row"
[ -s "$tmp/bin/leg-0.json" ] || fail "no stored row to copy"
START=$(date +%s)
kcat -t flows-dlq -P -H "sanzu_error=$err" /w/leg-0.json >"$tmp/out" 2>&1 || fail "producing a 0.1.0 record"
sleep 1
replay --group "$G-leg" --include-legacy
expect "legacy, unfixed" replayed=0 redlq=1
kcat -t flows-dlq -C -e -q -o -1 -f '%h\n' >"$tmp/hdr" 2>"$tmp/out" || fail "reading the redlq copy"
cp "$tmp/hdr" "$tmp/out"
grep -q 'sanzu_replay_run=' "$tmp/hdr" || fail "7b: last flows-dlq record is not the redlq copy"
! grep -q -e 'sanzu_stage=' -e 'sanzu_input_batch=' "$tmp/hdr" ||
  fail "7b: the redlq copy of a 0.1.0 record got sanzu_stage / sanzu_input_batch"
sleep 1
replay --group "$G-leg2"
expect "legacy copy, defaults" replayed=0 redlq=0 skipped_legacy=2
q "ALTER TABLE sanzu.flows_local ON CLUSTER sanzu DROP CONSTRAINT dlq_replay_reject" >"$tmp/out" 2>&1 ||
  fail "dropping constraint for step 7b"
n=$(rows flows 445 "$T_ROW" 1)
[ "$n" -eq 2 ] || fail "7b: $n rows stored, want 2 (the legacy row must not be stored)"

# 8. transient failure
row 41002 >"$tmp/bin/down-0.json" || fail "reading a stored row"
[ -s "$tmp/bin/down-0.json" ] || fail "no stored row to copy"
START=$(date +%s)
kcat -t flows-dlq -P -H "sanzu_error=$err" -H sanzu_stage=insert /w/down-0.json >"$tmp/out" 2>&1 ||
  fail "producing to flows-dlq"
n=$(dlq_count)
compose stop clickhouse-01 >"$tmp/out" 2>&1 || fail "stopping clickhouse-01"
# only clickhouse-01 is listed: with both URLs the sink would fail over to clickhouse-02 and the replay would finish
CLICKHOUSE_URLS=http://clickhouse-01:8123 timeout 180 make -s dlq-replay ARGS="--from $START --idle $IDLE --group $G-down" >"$tmp/down" 2>&1 &
pid=$!
sleep $((IDLE + 12))
kill -0 "$pid" 2>/dev/null || { cp "$tmp/down" "$tmp/out"; fail "outage: the replay gave up while ClickHouse was down"; }
# records outside --from are reported as skipped_filter at once; the target must not be acked yet
! grep -q -e '"action":"replayed"' -e '"action":"redlq"' "$tmp/down" ||
  { cp "$tmp/down" "$tmp/out"; fail "outage: a record was replayed or re-dead-lettered while ClickHouse was down"; }
compose start clickhouse-01 >"$tmp/out" 2>&1 || fail "starting clickhouse-01"
rc=0
wait "$pid" || rc=$?
cp "$tmp/down" "$tmp/out"
[ -z "${VERBOSE:-}" ] || { echo "step 8 (ClickHouse outage):"; grep -v "\"action\":\"skipped_filter\"" "$tmp/down"; }
[ "$rc" = 0 ] || fail "outage: replay exited $rc"
expect outage replayed=1 redlq=0
n2=$(rows flows 445 "$T_ROW" 1)
[ "$n2" -eq 3 ] || fail "outage: $n2 rows stored, want 3 (the two of step 7 and this one)"
[ "$(dlq_count)" -eq "$n" ] || fail "outage: records went to flows-dlq"
exit 0
