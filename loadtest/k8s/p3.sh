#!/usr/bin/env bash
# P3, replica scaling: exactly-once at a fixed offered RATE with N Connect replicas of CONNECT_CPU each.
#
#   LAB_VALUES=<values.yaml> CONNECT_IMAGE=<ref> DATA_IMAGE=<ref> loadtest/k8s/p3.sh [--apply]
#
# Without --apply (the default) it only prints what it would run; nothing touches the cluster.
# Per cell N: scale Connect to 0 (deploy/helm/README.md: before an upgrade that may change the image, the
# pipeline or the delivery mode), helm upgrade, wait for N/N Ready, wait until the group's lag is under
# DRAIN_LAG, steal.sh, prepare.sh, run.sh all (check, loader Job, warm-up, measure, delete the Job).
# A steal pre-check above STEAL_MAX_PCT records the cell INVALID without loading it. INVALID cells are
# not rerun by itself: rerun with REPLICAS_LIST=<the Ns>.
#
# Required: LAB_VALUES (the cluster's own values file), CONNECT_IMAGE, DATA_IMAGE.
# Knobs: REPLICAS_LIST ("2 4 6"), CONNECT_CPU (2), CONNECT_MEM (1Gi), RATE (50000), PODS (10), WARMUP (180),
# WINDOW (300), DRAIN_LAG (100000), DRAIN_MAX_S (600), ROLLOUT_TIMEOUT (600 s), STEAL_SECONDS (30),
# STEAL_MAX_PCT (5), OUT_DIR, and those of lib.sh (NS RELEASE KUBE_CONTEXT ...).
# Results: loadtest/k8s/results/p3-<stamp>/cells.tsv plus one directory per cell. Exit 0 every cell has a
# verdict PASS or FAIL, 1 some cell is INVALID or ERROR, 2 stopped. Never uninstalls, never deletes PVCs,
# never changes another namespace. It does not restore the release: the command is printed at the end.
set -euo pipefail
WINDOW=${WINDOW:-300}          # before lib.sh, whose default is 900
. "$(dirname "$0")/lib.sh"
APPLY=0
case ${1:-} in
  "") ;;
  --apply) APPLY=1 ;;
  -h|--help) sed -n '2,/^set /{/^set /!p}' "$0"; exit 0 ;;
  *) die "unknown argument $1" ;;
esac
[ $# -le 1 ] || die "too many arguments"
: "${LAB_VALUES:?set LAB_VALUES to the values file of the cluster}"
: "${CONNECT_IMAGE:?set CONNECT_IMAGE (the Sanzu Connect image reference)}"
: "${DATA_IMAGE:?set DATA_IMAGE (the bench data image reference)}"
[ -f "$LAB_VALUES" ] || die "LAB_VALUES=$LAB_VALUES: no such file"
REPLICAS_LIST=${REPLICAS_LIST:-2 4 6}
CONNECT_CPU=${CONNECT_CPU:-2}; CONNECT_MEM=${CONNECT_MEM:-1Gi}
DRAIN_LAG=${DRAIN_LAG:-100000}; DRAIN_MAX_S=${DRAIN_MAX_S:-600}
ROLLOUT_TIMEOUT=${ROLLOUT_TIMEOUT:-600}; STEAL_SECONDS=${STEAL_SECONDS:-30}
for n in $REPLICAS_LIST; do [[ $n =~ ^[1-9][0-9]*$ ]] || die "REPLICAS_LIST: '$n' is not a replica count"; done
[ $((RATE % PODS)) -eq 0 ] && [ $((RATE / PODS % 100)) -eq 0 ] || die "RATE=$RATE / PODS=$PODS must be a multiple of 100 per pod"
export RATE PODS WARMUP WINDOW NS RELEASE FULLNAME KUBE_CONTEXT STEAL_MAX_PCT
OUT_DIR=${OUT_DIR:-$K8S_DIR/results/p3-$(stamp)}
deploy=$FULLNAME-connect

show() { printf '+'; printf ' %q' "$@"; printf '\n'; }
kctl=(kubectl ${KUBE_CONTEXT:+--context "$KUBE_CONTEXT"} -n "$NS")
helm_base=(helm upgrade "$RELEASE" "$REPO/deploy/helm/sanzu" ${KUBE_CONTEXT:+--kube-context "$KUBE_CONTEXT"} -n "$NS")

upgrade_cmd() {  # N -> the array `up`
  up=("${helm_base[@]}" -f "$LAB_VALUES" -f "$K8S_DIR/values-bench.yaml"
    --set "images.connect=$CONNECT_IMAGE" --set "connect.dataVolume.image.reference=$DATA_IMAGE"
    --set connect.delivery=exactly-once --set connect.autoscaling.enabled=false
    --set "connect.replicas=$1"
    --set-string "connect.resources.requests.cpu=$CONNECT_CPU" --set-string "connect.resources.limits.cpu=$CONNECT_CPU"
    --set-string "connect.resources.requests.memory=$CONNECT_MEM" --set-string "connect.resources.limits.memory=$CONNECT_MEM")
}

restore_hint() {
  echo
  echo "Restore the lab release when done (p3.sh does not):"
  show "${kctl[@]}" scale "deploy/$deploy" --replicas=0
  show "${helm_base[@]}" -f "$LAB_VALUES" --set "images.connect=$CONNECT_IMAGE"
  echo "then check: ${kctl[*]} get deploy $deploy   (replicas and Ready as in the values)"
  [ "$APPLY" = 0 ] || echo "values before this run: $OUT_DIR/values-before.yaml"
}

if [ "$APPLY" = 0 ]; then
  echo "DRY RUN (--apply runs it): cells '$REPLICAS_LIST', ${CONNECT_CPU} CPU / $CONNECT_MEM per replica, offered $RATE/s, warm-up ${WARMUP}s, window ${WINDOW}s"
  for n in $REPLICAS_LIST; do
    echo "# cell: $n replicas"
    upgrade_cmd "$n"
    show "${kctl[@]}" scale "deploy/$deploy" --replicas=0
    show "${up[@]}"
    show "${kctl[@]}" scale "deploy/$deploy" "--replicas=$n"
    show "${kctl[@]}" rollout status "deploy/$deploy" "--timeout=${ROLLOUT_TIMEOUT}s"
    echo "# wait for lag < $DRAIN_LAG (measure.sh --lag, at most ${DRAIN_MAX_S}s)"
    show "$K8S_DIR/steal.sh" --seconds "$STEAL_SECONDS"
    show "$K8S_DIR/prepare.sh"
    show "$K8S_DIR/run.sh" all
  done
  restore_hint
  exit 0
fi

mkdir -p "$OUT_DIR"
say() { echo "$(date -u +%H:%M:%S) $*" | tee -a "$OUT_DIR/p3.log" >&2; }
printf 'replicas\tcpu_per_replica\toffered\tproduced_per_s\tstored_per_s\tlag_slope_per_s\tconnect_cores\tconnect_us_per_row\tclickhouse_cores\tclickhouse_us_per_row\tkeeper_cores\tkeeper_us_per_row\tkafka_cores\tkafka_us_per_row\tmax_node_steal_pct\tverdict\tstart_lag\n' >"$OUT_DIR/cells.tsv"

cell_row() {  # N verdict-if-no-summary cell-dir start-lag
  python3 -I - "$1" "$CONNECT_CPU" "$RATE" "$2" "$3/summary.json" "$4" >>"$OUT_DIR/cells.tsv" <<'PY'
import json, sys
n, cpu, rate, verdict, path, start_lag = sys.argv[1:]
try:
    s = json.load(open(path))
except (OSError, ValueError):
    s = {}
def v(x):
    return "missing" if x is None else str(x)
row = [n, cpu, rate, v(s.get("produced_per_s")), v(s.get("stored_per_s_window")), v(s.get("lag_slope_per_s_tail"))]
for c in ("connect", "clickhouse", "keeper", "kafka"):
    p = s.get("cpu_per_row", {}).get(c, {})
    row += [v(p.get("cpu_cores_mean")), v(p.get("cpu_us_per_row"))]
row += [v(s.get("steal_max_node_pct")), s.get("verdict", verdict), start_lag]
print("\t".join(row))
PY
}

loader_up=0; finished=0
# shellcheck disable=SC2329  # runs from the EXIT trap
on_exit() {
  rc=$?
  if [ "$loader_up" = 1 ]; then say "deleting the loader Job"; "$K8S_DIR/run.sh" down || say "WARNING: run.sh down failed: delete Job $LOADGEN_JOB yourself"; fi
  [ "$finished" = 1 ] || say "STOPPED before the last cell (exit $rc). Check connect.replicas: $deploy may be scaled to 0"
  restore_hint | tee -a "$OUT_DIR/p3.log"
}

# Refuse before changing anything
"${kctl[@]}" get deploy "$deploy" >/dev/null || die "Deployment $deploy not found in $NS"
! "${kctl[@]}" get job "$LOADGEN_JOB" >/dev/null 2>&1 || die "Job $LOADGEN_JOB exists: another run? (run.sh down)"
helm get values "$RELEASE" ${KUBE_CONTEXT:+--kube-context "$KUBE_CONTEXT"} -n "$NS" -o yaml >"$OUT_DIR/values-before.yaml" \
  || die "helm release $RELEASE not found in $NS"
trap on_exit EXIT
trap 'exit 130' INT TERM

drain() {  # before each load; sets lag_now: the lag, or "unknown"
  local start out lag unc
  start=$(date +%s); lag_now=unknown
  while :; do
    if out=$("$K8S_DIR/measure.sh" --lag 2>>"$OUT_DIR/p3.log"); then
      read -r lag unc <<<"$out"
      if [ "$unc" = 0 ]; then
        lag_now=$lag
        [ "$lag" -ge "$DRAIN_LAG" ] || { say "drained: lag $lag"; return 0; }
      else say "lag unknown: $unc partition(s) without a committed offset"; lag_now=unknown; fi
    else lag_now=unknown; fi
    [ $(($(date +%s) - start)) -lt "$DRAIN_MAX_S" ] || { say "WARNING: lag not under $DRAIN_LAG after ${DRAIN_MAX_S}s (lag $lag_now): this cell starts with a backlog"; return 0; }
    sleep 15
  done
}

bad=0
for n in $REPLICAS_LIST; do
  cell=$OUT_DIR/cell-$n
  [ ! -e "$cell" ] || cell=$cell-$(stamp)
  mkdir -p "$cell"
  say "cell $n replicas: helm upgrade"
  upgrade_cmd "$n"
  "${kctl[@]}" scale "deploy/$deploy" --replicas=0
  gone=0
  for _ in $(seq 60); do
    left=$("${kctl[@]}" get pods -l "app.kubernetes.io/component=connect,app.kubernetes.io/instance=$RELEASE" -o name)
    [ -n "$left" ] || { gone=1; break; }
    sleep 3
  done
  [ "$gone" = 1 ] || die "Connect pods still there after scale to 0: not upgrading"
  show "${up[@]}" | tee -a "$OUT_DIR/p3.log"
  "${up[@]}" 2>&1 | tee -a "$OUT_DIR/p3.log" || die "helm upgrade failed"
  "${kctl[@]}" scale "deploy/$deploy" "--replicas=$n"
  ready=""
  if "${kctl[@]}" rollout status "deploy/$deploy" "--timeout=${ROLLOUT_TIMEOUT}s"; then
    ready=$("${kctl[@]}" get deploy "$deploy" -o jsonpath='{.status.readyReplicas}')
  fi
  if [ "$ready" != "$n" ]; then
    say "cell $n: ${ready:-0}/$n replicas ready: ERROR"
    "${kctl[@]}" get pods -o wide >"$cell/pods-not-ready.txt" || true
    cell_row "$n" ERROR "$cell" unknown; bad=1; continue
  fi
  drain; start_lag=$lag_now   # a backlog (from before, or the previous cell) would count into stored/s
  rc=0
  RESULTS_DIR=$cell/precheck "$K8S_DIR/steal.sh" --seconds "$STEAL_SECONDS" | tee "$cell/steal-precheck.txt" || rc=$?
  if [ "$rc" != 0 ]; then
    verdict=INVALID; [ "$rc" = 3 ] || verdict=ERROR
    say "cell $n: steal pre-check exit $rc: $verdict, not loaded"
    cell_row "$n" "$verdict" "$cell" "$start_lag"; bad=1; continue
  fi
  # prepare.sh right before run.sh: selftests overwrite loadtest/k8s/out
  "$K8S_DIR/prepare.sh"
  loader_up=1
  rc=0
  RESULTS_DIR=$cell "$K8S_DIR/run.sh" all || rc=$?
  "$K8S_DIR/run.sh" down || die "cannot delete the loader Job"
  loader_up=0
  cell_row "$n" ERROR "$cell" "$start_lag"
  verdict=$(tail -n 1 "$OUT_DIR/cells.tsv" | cut -f16)
  say "cell $n: $verdict (run.sh exit $rc)"
  case $verdict in PASS|FAIL) ;; *) bad=1 ;; esac
done
finished=1
say "cells in $OUT_DIR/cells.tsv"
cat "$OUT_DIR/cells.tsv"
exit "$bad"
