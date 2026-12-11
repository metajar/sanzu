#!/usr/bin/env bash
# Offline checks of loadtest/k8s (no cluster, no Docker): shell syntax and shellcheck, prepare.sh
# output (loader config, manifests: kubeconform when available), summarize.py verdicts on synthetic
# runs, measure.sh end to end against test/fake-kubectl (a PASS run and a slow run that must FAIL),
# and the Helm overlay renders (helm, when available). Run: loadtest/k8s/selftest.sh
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here"
export KUBECONFIG=/dev/null          # nothing here may reach a real cluster
fail() { echo "selftest FAIL: $*" >&2; exit 1; }
tools=${SANZU_TOOLS_DIR:-$HOME/.cache/sanzu/tools}

for f in *.sh test/fake-kubectl; do bash -n "$f" || fail "syntax $f"; done
python3 -I -m py_compile mkloader.py render.py summarize.py || fail "python syntax"
rm -rf __pycache__
if command -v shellcheck >/dev/null; then shellcheck -x -S warning ./*.sh test/fake-kubectl || fail shellcheck; else echo "shellcheck not installed: skipped"; fi

# prepare.sh: 50k flows/s as 10 pods, 5000 flows/s each; the loader speaks TLS + SCRAM and fits a ConfigMap
RATE=50000 PODS=10 ./prepare.sh >/dev/null
grep -q 'enabled: true' out/loader.yaml && grep -q 'SCRAM-SHA-512' out/loader.yaml || fail "loader output not TLS+SCRAM"
! grep -q 'kafka:9092' out/loader.yaml || fail "plaintext broker in loader.yaml"
grep -q 'interval: "10.000ms"' out/loader.yaml && grep -q 'mapping: |' out/loader.yaml || fail "loader tick"
[ "$(grep -c 'count:' out/loader.yaml)" -ge 1 ] || fail "loader count"
[ "$(wc -c < out/loader.yaml)" -le 1000000 ] || fail "loader.yaml over 1 MB"
grep -q 'completions: 10' out/loadgen-job.yaml && grep -q 'parallelism: 10' out/loadgen-job.yaml || fail "job size"
! grep -q '@@' out/loadgen-job.yaml || fail "unrendered placeholder"
for bad in "RATE=50001 PODS=10" "RATE=50000 PODS=7" "RATE=50000 PODS=3"; do
  env $bad ./prepare.sh >/dev/null 2>&1 && fail "prepare accepted $bad" || true
done
RATE=50000 PODS=10 ./prepare.sh >/dev/null
if [ -x "$tools/kubeconform" ]; then
  "$tools/kubeconform" -strict -summary -kubernetes-version 1.34.0 out/loadgen-job.yaml out/configmap.yaml || fail kubeconform
else echo "kubeconform not found in $tools: skipped"; fi

# summarize.py on synthetic runs
mk() { # dir produced_rate stored_rate_after_60s lag_growth_per_s
  d=$1; mkdir -p "$d"; python3 - "$d" "$2" "$3" "$4" <<'PY'
import sys
d, prod, stored, growth = sys.argv[1], float(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4])
with open(d + "/samples.tsv", "w") as f:
    f.write("t\tproduced\tcommitted\tlag\tuncommitted\tshard0\tshard1\n")
    for i in range(31):
        t = 1000 + i * 30; p = prod * 30 * i; c = stored * 30 * i; lag = max(0, p - c)
        f.write("%d\t%d\t%d\t%d\t0\t%d\t%d\n" % (t, p, c, lag, c / 2, c / 2))
with open(d + "/cpu.tsv", "w") as f:
    f.write("t\tcomponent\tpod\tcpu_m\tmem_mi\n1000\tconnect\tc1\t4000\t900\n")
PY
}
tmp=$(mktemp -d); trap '[ -n "${KEEP_TMP:-}" ] && echo "kept $tmp" || rm -rf "$tmp"' EXIT
mk "$tmp/pass" 50000 50000 0
python3 -I summarize.py "$tmp/pass" --target 50000 >/dev/null || fail "healthy run did not PASS"
mk "$tmp/slow" 50000 40000 0
python3 -I summarize.py "$tmp/slow" --target 50000 >/dev/null && fail "run storing 80% passed" || true
mk "$tmp/gen" 30000 30000 0
python3 -I summarize.py "$tmp/gen" --target 50000 >/dev/null && fail "run producing 60% passed" || true
mk "$tmp/edge" 50000 49100 0      # 98.2% of target: just inside; lag grows 900/s: must FAIL on lag only
out=$(python3 -I summarize.py "$tmp/edge" --target 50000 || true)
echo "$out" | grep -q "lag grows" || fail "growing lag not reported"
echo "$out" | grep -q "stored .*< " && fail "98.2% stored wrongly failed the rate check" || true

# measure.sh end to end against the fake kubectl
mkdir -p "$tmp/bin"; cp test/fake-kubectl "$tmp/bin/kubectl"
# a fake clock (date +%s advances 7 s per call, sleep advances by its argument) lets a 15-minute window run in a second
cat >"$tmp/bin/date" <<'DATE'
#!/bin/sh
# fake clock: +7 s per call to `date +%s`
case "$*" in
  "+%s") f=${FAKE_CLOCK:?}; t=$(cat "$f" 2>/dev/null || echo 1800000000); echo $((t + 7)) > "$f"; echo "$t" ;;
  *) exec /bin/date "$@" ;;
esac
DATE
chmod +x "$tmp/bin/date"
cat >"$tmp/bin/sleep" <<'SLEEP'
#!/bin/sh
f=${FAKE_CLOCK:?}; t=$(cat "$f" 2>/dev/null || echo 1800000000); echo $((t + ${1:-0})) > "$f"
SLEEP
chmod +x "$tmp/bin/sleep"
for mode in "ok 100" "slow 60"; do
  set -- $mode
  FAKE_CLOCK="$tmp/clock.$1" FAKE_STATE="$tmp/state.$1" FAKE_STORE_FRAC=$2 PATH="$tmp/bin:$PATH" RESULTS_DIR="$tmp/res.$1" \
    RATE=50000 SAMPLE_INTERVAL=30 ./measure.sh --window 900 --interval 30 --no-wait-loadgen >"$tmp/out.$1" 2>&1 && rc=0 || rc=$?
  if [ "$1" = ok ]; then [ $rc = 0 ] || { cat "$tmp/out.$1"; fail "measure.sh on a healthy fake run: exit $rc"; }
  else [ $rc = 1 ] || { cat "$tmp/out.$1"; fail "measure.sh on a slow fake run: exit $rc (want 1)"; }; fi
  [ "$(wc -l < "$tmp/res.$1/samples.tsv")" -gt 20 ] || fail "measure.sh $1: too few samples"
  grep -q connect "$tmp/res.$1/cpu.tsv" && grep -q loadgen "$tmp/res.$1/cpu.tsv" || fail "cpu.tsv components"
done
grep -q '^PASS' "$tmp/res.ok/summary.txt" || fail "no PASS line"
grep -q '^FAIL' "$tmp/res.slow/summary.txt" || fail "no FAIL line"

# the chart takes the bench data overlay (helm template, no cluster)
if [ -x "$tools/helm" ]; then
  repo=$(cd "$here/../.." && pwd)
  "$tools/helm" template sanzu "$repo/deploy/helm/sanzu" -n sanzu -f "$repo/deploy/helm/examples/k3s-values.yaml" \
    -f values-bench.yaml --set images.connect=r/c:1 --set connect.dataVolume.image.reference=r/d:1 \
    --show-only templates/connect/deployment.yaml | grep -q 'reference: r/d:1' || fail "helm overlay: data image volume missing"
else echo "helm not found in $tools: skipped"; fi
echo "selftest ok"
