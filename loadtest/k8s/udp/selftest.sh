#!/usr/bin/env bash
# Offline checks of loadtest/k8s/udp (no cluster, no Docker): shell syntax and shellcheck, the sender's own selftest
# (encoding, sequence numbers, pacing against a loopback socket), prepare.sh output (kubeconform when available),
# summarize.py verdicts on synthetic runs (PASS, producer capped, UDP loss, decode capped, sender short, Connect slow,
# ClickHouse slow) and measure.sh end to end against test/fake-kubectl (PASS, producer capped, UDP loss).
# Run: loadtest/k8s/udp/selftest.sh   (loadtest/k8s/selftest.sh covers the Kafka-direct loader)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here"
export KUBECONFIG=/dev/null          # nothing here may reach a real cluster
fail() { echo "udp selftest FAIL: $*" >&2; exit 1; }
tools=${SANZU_TOOLS_DIR:-$HOME/.cache/sanzu/tools}

for f in *.sh test/fake-kubectl; do bash -n "$f" || fail "syntax $f"; done
python3 -I -m py_compile summarize.py test/mkrun.py || fail "python syntax"
rm -rf __pycache__ test/__pycache__
if command -v shellcheck >/dev/null; then shellcheck -x -S warning ./*.sh test/fake-kubectl || fail shellcheck; else echo "shellcheck not installed: skipped"; fi

python3 sender.py --selftest >/dev/null || fail "sender.py --selftest"
rm -rf __pycache__ ../../../generator/__pycache__

# prepare.sh: 50k flows/s as 25 pods x 2,000 flows/s
RATE=50000 PODS=25 ./prepare.sh >/dev/null
grep -q 'completions: 25' out/udpgen-job.yaml && grep -q 'parallelism: 25' out/udpgen-job.yaml || fail "job size"
grep -q 'value: "2000"' out/udpgen-job.yaml || fail "per pod rate"
grep -q 'value: "sanzu-goflow2.sanzu.svc"' out/udpgen-job.yaml || fail "target is not the collector Service"
grep -q 'runAsNonRoot: true' out/udpgen-job.yaml && grep -q 'readOnlyRootFilesystem: true' out/udpgen-job.yaml \
  && grep -q 'drop: \[ALL\]' out/udpgen-job.yaml && grep -q 'backoffLimit: 0' out/udpgen-job.yaml || fail "pod security / backoffLimit"
grep -q 'topologySpreadConstraints' out/udpgen-job.yaml || fail "spread"
! grep -q '@@' out/udpgen-job.yaml || fail "unrendered placeholder"
grep -q 'sender.py:' out/udpgen-code.yaml && grep -q 'flowgen.py:' out/udpgen-code.yaml || fail "code ConfigMap"
[ "$(wc -c < out/udpgen-code.yaml)" -le 1000000 ] || fail "code ConfigMap over 1 MiB"
for bad in "RATE=50001 PODS=25" "RATE=50000 PODS=7" "UDPGEN_RECORDS=31" "UDPGEN_RECORDS=0" "UDPGEN_FORMAT=sflow"; do
  env RATE=50000 PODS=25 $bad ./prepare.sh >/dev/null 2>&1 && fail "prepare accepted $bad" || true
done
RATE=5000 PODS=2 WARMUP=30 WINDOW=120 LOADGEN_SLACK=60 ./prepare.sh >/dev/null
grep -q 'value: "2500"' out/udpgen-job.yaml && grep -q 'value: "210"' out/udpgen-job.yaml || fail "smoke render (2 pods x 2500, 210 s)"
RATE=50000 PODS=25 ./prepare.sh >/dev/null
if [ -x "$tools/kubeconform" ]; then
  "$tools/kubeconform" -strict -summary -kubernetes-version 1.34.0 out/udpgen-job.yaml out/udpgen-code.yaml || fail kubeconform
else echo "kubeconform not found in $tools: skipped"; fi

tmp=$(mktemp -d); trap '[ -n "${KEEP_TMP:-}" ] && echo "kept $tmp" || rm -rf "$tmp"' EXIT

# summarize.py on synthetic runs: verdict and the first stage named
stage() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["first_short_stage"])' "$1/summary.json"; }
for sc in pass producer udploss decode sender connect clickhouse; do
  mkdir -p "$tmp/$sc"; python3 test/mkrun.py "$tmp/$sc" "$sc"
  rc=0; python3 -I summarize.py "$tmp/$sc" --target 50000 >"$tmp/$sc.out" || rc=$?
  case $sc in
    pass) [ $rc = 0 ] && [ "$(stage "$tmp/$sc")" = None ] && grep -q '^PASS' "$tmp/$sc.out" || fail "healthy run did not PASS" ;;
    producer) want="goflow2 Kafka producer" ;;
    udploss) want="kernel/UDP" ;;
    decode) want="goflow2 decode" ;;
    sender) want="sender" ;;
    connect) want="Connect" ;;
    clickhouse) want="ClickHouse" ;;
  esac
  if [ "$sc" != pass ]; then
    [ $rc = 1 ] || fail "$sc: summarize exit $rc (want 1)"
    [ "$(stage "$tmp/$sc")" = "$want" ] || { cat "$tmp/$sc.out"; fail "$sc: first stage '$(stage "$tmp/$sc")', want '$want'"; }
  fi
done
# a counter reset (collector pod restart) must not turn into a negative delta
python3 - "$tmp/pass" "$tmp/reset" <<'PY'
import shutil, sys
src, dst = sys.argv[1:]
shutil.copytree(src, dst)
rows = open(dst + "/collector.tsv").read().splitlines()
out = [rows[0]]
for r in rows[1:]:
    c = r.split("\t")
    if c[1].endswith("-0") and int(c[0]) >= 1_800_000_000 + 15 * 30:   # pod 0 restarted at sample 15: counters from 0 again
        base = 1_800_000_000 + 15 * 30
        k = (int(c[0]) - base) / 30
        for i in (2, 3):
            c[i] = str(int(50000 * 30 * k / 3 * (1 if i == 2 else 1 / 28)))
    out.append("\t".join(c))
open(dst + "/collector.tsv", "w").write("\n".join(out) + "\n")
PY
python3 -I summarize.py "$tmp/reset" --target 50000 >"$tmp/reset.out" || { cat "$tmp/reset.out"; fail "counter reset made a healthy run fail"; }

# measure.sh end to end against the fake kubectl; a fake clock lets a 15-minute window run in a second
mkdir -p "$tmp/bin"; cp test/fake-kubectl "$tmp/bin/kubectl"
cat >"$tmp/bin/date" <<'DATE'
#!/bin/sh
case "$*" in
  "+%s") f=${FAKE_CLOCK:?}; t=$(cat "$f" 2>/dev/null || echo 1800000000); echo $((t + 7)) > "$f"; echo "$t" ;;
  *) exec /bin/date "$@" ;;
esac
DATE
cat >"$tmp/bin/sleep" <<'SLEEP'
#!/bin/sh
f=${FAKE_CLOCK:?}; t=$(cat "$f" 2>/dev/null || echo 1800000000); echo $((t + ${1:-0})) > "$f"
SLEEP
chmod +x "$tmp/bin/date" "$tmp/bin/sleep"
for mode in pass producer udploss; do
  FAKE_CLOCK="$tmp/clock.$mode" FAKE_STATE="$tmp/state.$mode" FAKE_MODE=$mode PATH="$tmp/bin:$PATH" RESULTS_DIR="$tmp/res.$mode" \
    RATE=50000 SAMPLE_INTERVAL=30 ./measure.sh --window 900 --interval 30 --no-wait-loadgen >"$tmp/out.$mode" 2>&1 && rc=0 || rc=$?
  if [ $mode = pass ]; then [ $rc = 0 ] || { cat "$tmp/out.$mode"; fail "measure.sh on a healthy fake run: exit $rc"; }
  else [ $rc = 1 ] || { cat "$tmp/out.$mode"; fail "measure.sh on a $mode fake run: exit $rc (want 1)"; }; fi
  r=$tmp/res.$mode
  [ "$(wc -l < "$r/samples.tsv")" -gt 20 ] || fail "measure.sh $mode: too few samples"
  [ "$(cut -f2 "$r/collector.tsv" | sort -u | grep -c goflow2)" = 3 ] || fail "$mode: collector.tsv should hold 3 pods"
  [ "$(cut -f2 "$r/sender.tsv" | sort -u | grep -c udpgen)" = 5 ] || fail "$mode: sender.tsv should hold the 5 fake sender pods"
  grep -q goflow2 "$r/cpu.tsv" && grep -q udpgen "$r/cpu.tsv" && grep -q connect "$r/cpu.tsv" || fail "$mode: cpu.tsv components"
  grep -q 'idempotent' "$r/collector-spec.txt" || fail "$mode: collector-spec.txt"
  want=None; [ $mode = producer ] && want="goflow2 Kafka producer"; [ $mode = udploss ] && want="kernel/UDP"
  [ "$(stage "$r")" = "$want" ] || { cat "$r/summary.txt"; fail "measure.sh $mode: first stage '$(stage "$r")', want '$want'"; }
done
python3 - "$tmp/res.pass" <<'PY' || fail "measure.sh pass run: numbers"
import json, sys
s = json.load(open(sys.argv[1] + "/summary.json"))
assert abs(s["sent_per_s"] - 50000) < 1500 and abs(s["decoded_per_s"] - 50000) < 1500, s   # the fake clock skews the window a little
assert s["goflow2_dropped_packets"] == 0 and s["goflow2_kafka_dropped_flows"] == 0 and s["kernel_udp_rcvbuf_errors"] == 0, s
assert len(s["collectors"]) == 3 and s["cpu"]["goflow2"]["pods"] == 3, s
PY
echo "udp selftest ok"
