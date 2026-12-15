#!/bin/sh
# Paired, alternating A/B load-test runs on ONE stack slot, one run at a time.
#   loadtest/ab.sh <reps> <tagA>=<dirA> <tagB>=<dirB> [<tagC>=<dirC>...]   (each dir: a checkout with its own .env = this slot)
# Every run is `loadtest/run.sh` in that checkout with the caller's LOADTEST_*/CONNECT_* environment; its
# report.{txt,json} is copied to $AB_OUT (default docs/benchmarks/results) as <stamp>-<series>-<tag>-rep<N>.{txt,json}
# ($AB_SERIES, default AB). Every rep starts one arm later (A B, B A, A B ...; three arms: A B C, B C A, C A B).
# A run is valid only if the report says PASS and the backlog drained; an invalid run is renamed *-INVALID-<k>
# (kept) and redone, at most $AB_MAX_REDO (default 2) times per slot, so a starved run never enters a summary.
# AB_ALLOW_BELOW_RATE=1: a run is valid when drained with loss <= 0.1 % even if the sustained rate is below the target.
# Quiet-window mode (set AB_MAX_LOAD, e.g. 4): before each run (own stack is down then) wait, polling every 30 s, until the
# host 1-minute load is <= AB_MAX_LOAD, at most AB_LOAD_WAIT_S (default 600) per attempt; a wait that times out counts as
# a rejected attempt (same redo cap) and the run is then skipped if the cap is used up. AB_DEADLINE_S (default none) stops
# starting new runs after that many seconds since the start. AB_SHARED_IMAGE=1 and AB_ENV_<tag> run two modes of ONE build.
# AB_MIN_FREE_GB (default 0: off): stop before a run when the filesystem of Docker's root folder has less free.
# AB_STOP_SLOWER_PCT=<n> (default 0: off): an arm that stored over n % fewer sustained rows/s than the first arm in rep 1
# is left out from rep 2 on; when only the first arm is left the series stops (exit 4). Use it with
# AB_ALLOW_BELOW_RATE=1, else the slow run is redone as invalid. AB_KEEP="<tag> <tag>": arms that stay however slow.
# A run that ends before its report is written counts as an attempt and saves nothing.
# (Both arms may name the same dir.) Summaries: loadtest/ab_summary.py.
set -u
here=$(cd "$(dirname "$0")/.." && pwd)
reps=$1; shift
out=${AB_OUT:-$here/docs/benchmarks/results}
series=${AB_SERIES:-AB}
max_redo=${AB_MAX_REDO:-2}
wait_s=${AB_LOAD_WAIT_S:-600}
t0=$(date +%s)
mkdir -p "$out"
load() { cut -d' ' -f1 /proc/loadavg; }
quiet() {  # 0 when load <= AB_MAX_LOAD within the wait (always 0 when AB_MAX_LOAD is unset)
  [ -n "${AB_MAX_LOAD:-}" ] || return 0
  w=0
  while :; do
    awk -v l="$(load)" -v m="$AB_MAX_LOAD" 'BEGIN{exit !(l<=m)}' && return 0
    [ "$w" -ge "$wait_s" ] && return 1
    sleep 30; w=$((w+30))
  done
}
valid() {  # $1 = report.json
  python3 - "$1" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
import os
if os.environ.get("AB_ALLOW_BELOW_RATE") == "1":   # max-sustained test: a rate below the target is the result, not a failure
    ok = r["drain_s"] is not None and r["loss_pct"] <= 0.1 and r["duplicates"] is not None
else:
    ok = r["result"] == "PASS" and r["drain_s"] is not None and r["duplicates"] is not None
fs = os.environ.get("LOADTEST_FSYNC") or "0"   # the arm's: the report must have run with it, and measured INSERTs
got = r.get("fsync") or {"mode": 0, "ok": True}   # (a checkout from before LOADTEST_FSYNC: mode 0)
if str(got["mode"]) != fs or not got["ok"] or (fs != "0" and not ((r.get("exact") or {}).get("inserts") or {}).get("n")):
    ok = False
want = os.environ.get("SANZU_VERSION", "")
for c in (r.get("connect_containers") or []):
    if c["image_ref"].startswith("sanzu-connect:") and c["image_ref"] != "sanzu-connect:" + want:
        ok = False   # ran another tag's image
sys.exit(0 if ok else 1)
PY
}
i=1
while [ "$i" -le "$reps" ]; do
  shift_by=$(( (i - 1) % $# )); n=0; arms="" wrapped=""
  for a in "$@"; do if [ "$n" -lt "$shift_by" ]; then wrapped="$wrapped $a"; else arms="$arms $a"; fi; n=$((n+1)); done
  arms="$arms $wrapped" rates=""
  for arm in $arms; do
    tag=${arm%%=*}; dir=${arm#*=}
    k=0
    while :; do
      if [ -n "${AB_DEADLINE_S:-}" ] && [ $(( $(date +%s) - t0 )) -ge "$AB_DEADLINE_S" ]; then
        echo "ab: deadline reached, not starting rep $i arm $tag"; break; fi
      if ! quiet; then
        echo "ab: host load stayed above $AB_MAX_LOAD for ${wait_s}s before rep $i arm $tag (rejected, attempt $k)"
        k=$((k+1)); [ "$k" -gt "$max_redo" ] && { echo "ab: giving up rep $i arm $tag"; break; }; continue
      fi
      # private image tag per arm (docker tags are global on this host): builds of other worktrees cannot replace it
      # AB_SHARED_IMAGE=1: both arms are the same commit and the same image (tag u4-ab-<sha>); only the environment differs
      if [ "${AB_SHARED_IMAGE:-}" = 1 ]; then
        export SANZU_VERSION="u4-ab-$(git -C "$dir" rev-parse --short HEAD)"
        # build once: the first run removes any stale tag and builds; every later run reuses that exact image (one image ID)
        if [ -z "${ab_built:-}" ]; then docker rmi -f "sanzu-connect:$SANZU_VERSION" >/dev/null 2>&1; unset LOADTEST_BUILD_FLAG; ab_built=1
        else export LOADTEST_BUILD_FLAG=""; fi
      else export SANZU_VERSION="u4-$tag-$(git -C "$dir" rev-parse --short HEAD)"; fi
      if [ "${AB_MIN_FREE_GB:-0}" -gt 0 ]; then
        free=$(df -P -B1000000000 "$(docker info -f '{{.DockerRootDir}}')" | awk 'NR==2 {print $4}')
        [ "${free:-0}" -ge "$AB_MIN_FREE_GB" ] || { echo "ab: ${free:-?} GB free, under AB_MIN_FREE_GB=$AB_MIN_FREE_GB: stopping"; exit 3; }
      fi
      # per-arm environment: AB_ENV_<tag>="NAME=value NAME2=value2", exported only in the subshells of this run, so
      # a name set for one arm is never seen by the other
      armenv=$(eval "echo \"\${AB_ENV_$tag:-}\"")
      t_run=$(date +%s)
      before=$(ls -1d "$dir"/loadtest/results/*/ 2>/dev/null | sort | tail -1)
      echo "ab: rep $i arm $tag ($dir) attempt $k host load $(load) image tag sanzu-connect:$SANZU_VERSION"
      (for kv in $armenv; do export "$kv"; done; cd "$dir" && sh loadtest/run.sh) || echo "ab: run exited non-zero"
      latest=$(ls -1d "$dir"/loadtest/results/*/ 2>/dev/null | sort | tail -1)
      if [ "$latest" = "$before" ] || [ ! -f "$latest/report.json" ]; then
        # never take the report of the run before this one
        echo "ab: rep $i arm $tag attempt $k wrote no report (rejected)"
        k=$((k+1)); [ "$k" -gt "$max_redo" ] && { echo "ab: giving up rep $i arm $tag"; break; }; continue
      fi
      stamp=$(basename "$latest")
      if (for kv in $armenv; do export "$kv"; done; valid "$latest/report.json"); then name="$stamp-$series-$tag-rep$i"; ok=1; else name="$stamp-$series-$tag-rep$i-INVALID-$k"; ok=0; fi
      cp "$latest/report.txt" "$out/$name.txt"; cp "$latest/report.json" "$out/$name.json"
      echo "ab: saved $out/$name.{txt,json} valid=$ok ($(( $(date +%s) - t_run )) s for the whole run)"
      if [ "$ok" = 1 ]; then
        rate=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1])).get("sustained_rows_per_s") or 0)' "$latest/report.json")
        rates="$rates $tag=$rate"
        break
      fi
      k=$((k+1)); [ "$k" -gt "$max_redo" ] && { echo "ab: giving up rep $i arm $tag (invalid x$k)"; break; }
      [ -n "${AB_MAX_LOAD:-}" ] || sleep 0
    done
  done
  if [ "$i" = 1 ] && [ "${AB_STOP_SLOWER_PCT:-0}" != 0 ]; then
    slow=$(echo "$rates" | awk -v first="${1%%=*}" -v p="$AB_STOP_SLOWER_PCT" '{
      for (j = 1; j <= NF; j++) { split($j, x, "="); r[x[1]] = x[2] }
      if (first in r) for (t in r) if (r[t] < r[first] * (1 - p / 100)) printf " %s ", t }')
    n=$#
    for a in "$@"; do   # rotate through the arms, keeping those that are not slow
      shift
      case " ${AB_KEEP:-} " in *" ${a%%=*} "*) set -- "$@" "$a"; continue ;; esac
      case "$slow" in *" ${a%%=*} "*) dropped="${dropped:-} ${a%%=*}" ;; *) set -- "$@" "$a" ;; esac
    done
    [ $# = "$n" ] || echo "ab: rep 1 sustained rows/s:$rates; over $AB_STOP_SLOWER_PCT % fewer than the first arm, left out from now on:$dropped"
    [ $# -gt 1 ] || { echo "ab: only the first arm is left: stopping"; exit 4; }
  fi
  i=$((i+1))
done
echo "ab: finished in $(( $(date +%s) - t0 )) s"
