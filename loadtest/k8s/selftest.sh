#!/usr/bin/env bash
# Offline checks of loadtest/k8s (no cluster, no Docker): shell syntax and shellcheck, prepare.sh
# output (loader config, manifests: kubeconform when available), summarize.py verdicts on synthetic
# runs (steal above/below the limit, missing steal data, CPU per row), measure.sh and steal.sh end to end
# against test/fake-kubectl (PASS, slow FAIL, INVALID), p3.sh dry run and --apply against fakes, and the Helm overlay renders (helm, when available). Run: loadtest/k8s/selftest.sh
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
import os, sys
d, prod, stored, growth = sys.argv[1], float(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4])
with open(d + "/samples.tsv", "w") as f:
    f.write("t\tproduced\tcommitted\tlag\tuncommitted\tshard0\tshard1\n")
    for i in range(31):
        t = 1000 + i * 30; p = prod * 30 * i; c = stored * 30 * i; lag = max(0, p - c)
        f.write("%d\t%d\t%d\t%d\t0\t%d\t%d\n" % (t, p, c, lag, c / 2, c / 2))
with open(d + "/cpu.tsv", "w") as f:
    f.write("t\tcomponent\tpod\tcpu_m\tmem_mi\n")
    for i in range(31):
        for comp, m in (("connect", 4000), ("clickhouse", 2000), ("keeper", 100)):
            f.write("%d\t%s\tp\t%d\t900\n" % (1000 + i * 30, comp, m))
with open(d + "/steal-nodes.tsv", "w") as f:
    f.write("n1\tpod1\nn2\tpod2\nn3\t-\n")
# STEAL=pct of n2 everywhere; SPIKE="i,j" intervals at 20 %; DROP="i,j" rounds in which n2 could not be read
steal = float(os.environ.get("STEAL", "1"))
spike = [int(x) for x in os.environ.get("SPIKE", "").split(",") if x]
drop = [int(x) for x in os.environ.get("DROP", "").split(",") if x]
with open(d + "/steal-raw.tsv", "w") as f:
    f.write("t\tnode\tpod\tuser\tnice\tsystem\tidle\tiowait\tirq\tsoftirq\tsteal\n")
    st = {"n1": 0, "n2": 0}
    for i in range(31):
        for n in ("n1", "n2"):
            if i:
                st[n] += round(100 * (20 if n == "n2" and i in spike else steal if n == "n2" else 1))
            if not (n == "n2" and i in drop):
                f.write("%d\t%s\tp\t%d\t0\t0\t%d\t0\t0\t0\t%d\n" % (1000 + i * 30, n, i * 5000, i * 5000 - st[n], st[n]))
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

# steal verdicts and CPU per stored row
sm() { python3 -I summarize.py "$1" --target 50000 ${2:+--steal-max "$2"} >/dev/null && echo 0 || echo $?; }
jq_() { python3 -c 'import json,sys; print(eval("s"+sys.argv[2], {"s": json.load(open(sys.argv[1] + "/summary.json"))}))' "$@"; }
[ "$(jq_ "$tmp/pass" '["cpu_per_row"]["connect"]["cpu_us_per_row"]')" = 80.0 ] || fail "connect us/row (4 cores / 50000 rows/s = 80)"
[ "$(jq_ "$tmp/pass" '["cpu_per_row"]["keeper"]["cpu_us_per_row"]')" = 2.0 ] || fail "keeper us/row"
[ "$(jq_ "$tmp/pass" '["cpu_per_row"]["kafka"]["cpu_us_per_row"]')" = None ] || fail "unsampled kafka must be missing, not 0"
grep -q 'kafka *missing cores *missing' "$tmp/pass/summary.txt" || fail "missing per-row CPU not shown"
grep -q 'n3 *not measured' "$tmp/pass/summary.txt" || fail "node without pod not reported"
STEAL=4.9 mk "$tmp/under" 50000 50000 0; [ "$(sm "$tmp/under")" = 0 ] || fail "4.9% steal not PASS"
STEAL=6 mk "$tmp/over" 50000 50000 0; [ "$(sm "$tmp/over")" = 3 ] || fail "6% steal not INVALID"
grep -q 'INVALID: steal above 5% on node n2' "$tmp/over/summary.txt" || fail "INVALID does not name the node"
grep -q '^INVALID' "$tmp/over/summary.txt" || fail "no INVALID line"
[ "$(sm "$tmp/over" off)" = 0 ] || fail "STEAL_MAX_PCT=off did not PASS"
[ "$(sm "$tmp/over" 10)" = 0 ] || fail "higher limit did not PASS"
STEAL=6 mk "$tmp/overfail" 50000 40000 0; [ "$(sm "$tmp/overfail")" = 3 ] || fail "INVALID must beat FAIL"
SPIKE=7 mk "$tmp/one" 50000 50000 0; [ "$(sm "$tmp/one")" = 0 ] || fail "one interval above the limit must not invalidate"
SPIKE=7,20 mk "$tmp/two" 50000 50000 0; [ "$(sm "$tmp/two")" = 3 ] || fail "two intervals above the limit"
DROP=12 mk "$tmp/drop1" 50000 50000 0; [ "$(sm "$tmp/drop1")" = 0 ] || fail "one failed read is covered by the next"
DROP=12,13,14 mk "$tmp/gap" 50000 50000 0; [ "$(sm "$tmp/gap")" = 3 ] || fail "three failed reads must be missing data"
DROP=28,29,30 mk "$tmp/short" 50000 50000 0; [ "$(sm "$tmp/short")" = 3 ] || fail "readings ending early"
mk "$tmp/nosteal" 50000 50000 0; rm "$tmp/nosteal/steal-raw.tsv"
[ "$(sm "$tmp/nosteal")" = 3 ] || fail "missing steal data not INVALID"
[ "$(sm "$tmp/nosteal" off)" = 0 ] || fail "missing steal data with off"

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
[ "$(awk 'NR>1 {print $2}' "$tmp/res.ok/steal.tsv" | sort -u | wc -l)" = 3 ] || fail "steal.tsv: not all 3 nodes"

# a stolen node -> INVALID; a pod without cat -> the node's next pod; no readable pod -> INVALID
fake() { env FAKE_CLOCK="$tmp/clock.$1" FAKE_STATE="$tmp/state.$1" PATH="$tmp/bin:$PATH" RATE=50000 "${@:2}"; }
m() { rc=0; fake "$1" RESULTS_DIR="$tmp/res.$1" "${@:2}" ./measure.sh --window 300 --no-wait-loadgen >"$tmp/out.$1" 2>&1 || rc=$?; }
m steal FAKE_STEAL=k8s-worker-2:12; [ $rc = 3 ] || { cat "$tmp/out.steal"; fail "stolen node: exit $rc (want 3)"; }
grep -q 'INVALID: steal mean 12.0% over the window on node k8s-worker-2' "$tmp/res.steal/summary.txt" || fail "steal mean not named"
m nocat FAKE_NOEXEC=sanzu-goflow2-x; [ $rc = 0 ] || { cat "$tmp/out.nocat"; fail "exec fallback: exit $rc"; }
grep -q 'k8s-cp-1.sanzu-kafka-dual-0' "$tmp/res.nocat/steal-raw.tsv" || fail "fallback pod not used"
m noexec "FAKE_NOEXEC=sanzu-goflow2-x sanzu-kafka-dual-0"; [ $rc = 3 ] || fail "unreadable node: exit $rc (want 3)"
grep -q 'steal data missing on node k8s-cp-1' "$tmp/res.noexec/summary.txt" || fail "unreadable node not named"

# steal.sh
st_() { rc=0; fake "$1" "${@:2}" ./steal.sh --seconds 30 >"$tmp/out.$1" 2>&1 || rc=$?; }
st_ s1; [ $rc = 0 ] && grep -q 'k8s-worker-1 *1.00' "$tmp/out.s1" || { cat "$tmp/out.s1"; fail "steal.sh quiet nodes: exit $rc"; }
st_ s2 FAKE_STEAL=k8s-worker-1:40; [ $rc = 3 ] && grep -q '40.00' "$tmp/out.s2" || fail "steal.sh stolen node: exit $rc"
st_ s3 FAKE_EMPTY_NODE=k8s-cp-1; [ $rc = 0 ] && grep -q 'k8s-cp-1 *not measured' "$tmp/out.s3" || fail "steal.sh empty node: exit $rc"
fake lag ./measure.sh --lag >"$tmp/out.lag" 2>&1 || fail "measure.sh --lag"
grep -Eq '^[0-9]+ 0$' "$tmp/out.lag" || fail "measure.sh --lag output"

# p3.sh: dry run is the default and calls nothing; --apply against the fakes
printf '#!/bin/sh\necho "helm $*" >>"$FAKE_CALLS"\n' >"$tmp/bin/helm"; chmod +x "$tmp/bin/helm"
echo '{}' >"$tmp/lab.yaml"
p3=(LAB_VALUES="$tmp/lab.yaml" CONNECT_IMAGE=r/c:1 DATA_IMAGE=r/d:1)
: >"$tmp/calls"
fake dry FAKE_CALLS="$tmp/calls" "${p3[@]}" ./p3.sh >"$tmp/out.dry" 2>&1 || { cat "$tmp/out.dry"; fail "p3 dry run"; }
[ ! -s "$tmp/calls" ] || fail "p3 dry run called the cluster"
for n in 2 4 6; do grep -q "connect.replicas=$n " "$tmp/out.dry" || fail "p3 dry run: no cell $n"; done
grep -q 'images.connect=r/c:1' "$tmp/out.dry" && grep -q 'reference=r/d:1' "$tmp/out.dry" && grep -q 'resources.limits.cpu=2' "$tmp/out.dry" \
  && grep -q 'Restore the lab release' "$tmp/out.dry" || fail "p3 dry run output"
! grep -Eq 'uninstall|delete (pvc|ns|namespace)' "$tmp/out.dry" || fail "p3 dry run destroys something"
for v in LAB_VALUES CONNECT_IMAGE DATA_IMAGE; do
  fake dry "${p3[@]}" $v= ./p3.sh >/dev/null 2>&1 && fail "p3 ran without $v" || true
done
rc=0; fake p3 FAKE_CALLS="$tmp/calls" "${p3[@]}" REPLICAS_LIST="2 4" WARMUP=30 WINDOW=300 OUT_DIR="$tmp/p3" ./p3.sh --apply >"$tmp/out.p3" 2>&1 || rc=$?
[ $rc = 0 ] || { cat "$tmp/out.p3"; fail "p3 --apply: exit $rc"; }
[ "$(awk -F'\t' 'NR>1 && NF==17 && $16=="PASS" && $8+0>0 {print $1}' "$tmp/p3/cells.tsv" | tr '\n' ' ')" = "2 4 " ] || { cat "$tmp/p3/cells.tsv"; fail "cells.tsv"; }
grep -q 'drained: lag' "$tmp/p3/p3.log" || fail "p3 did not wait for the lag"
[ "$(grep -c '^helm upgrade' "$tmp/calls")" = 2 ] || fail "p3 helm upgrades"
[ "$(grep -c 'delete job' "$tmp/calls")" -ge 2 ] || fail "p3 did not delete the loader Job"
! grep -Eq 'uninstall|delete (pvc|ns|namespace)' "$tmp/calls" || fail "p3 destroys something"
! grep -E '(^kubectl| )-n ' "$tmp/calls" | grep -qv -- '-n sanzu' || fail "p3 touched another namespace"
rc=0; fake p3s FAKE_CALLS="$tmp/calls.s" FAKE_STEAL=k8s-worker-1:30 "${p3[@]}" REPLICAS_LIST=2 OUT_DIR="$tmp/p3s" ./p3.sh --apply >"$tmp/out.p3s" 2>&1 || rc=$?
[ $rc = 1 ] && [ "$(tail -n 1 "$tmp/p3s/cells.tsv" | cut -f16)" = INVALID ] || { cat "$tmp/out.p3s"; fail "p3 steal pre-check: exit $rc"; }
! grep -q ' apply ' "$tmp/calls.s" || fail "p3 loaded a cell that failed the steal pre-check"
RATE=50000 PODS=10 ./prepare.sh >/dev/null   # leave out/ as a plain prepare would

# the chart takes the bench data overlay (helm template, no cluster)
if [ -x "$tools/helm" ]; then
  repo=$(cd "$here/../.." && pwd)
  "$tools/helm" template sanzu "$repo/deploy/helm/sanzu" -n sanzu -f "$repo/deploy/helm/examples/k3s-values.yaml" \
    -f values-bench.yaml --set images.connect=r/c:1 --set connect.dataVolume.image.reference=r/d:1 \
    --show-only templates/connect/deployment.yaml | grep -q 'reference: r/d:1' || fail "helm overlay: data image volume missing"
else echo "helm not found in $tools: skipped"; fi
echo "selftest ok"
