#!/bin/sh
# CI entry point (.woodpecker.yaml). Usage: ci/run.sh check | suite
#   check  stack-free tests: make test test-enrichment-degraded test-helm test-monitoring-rules test-release test-enrichers
#          (needs Docker for the pinned tool images, python3, Go, curl; no stack, no cluster)
#   suite  the full suite: make down, make smoke, every `test*` make target, make down
#          (needs Docker and Compose; brings the whole stack up on this host; duration of
#          the current target list not re-measured)
# In CI ($CI set, as Woodpecker does) ci/env (project sanzu-ci, its own host ports) becomes
# .env, so a CI run never touches a developer's stack; locally the existing .env is kept. Prints one line per target and a summary; exit 1 if any failed.
# Full output of each target: .ci-logs/<target>.log.
#
# Docker bind mounts are resolved by the Docker daemon on the HOST: the checkout and
# TMPDIR must exist at the same path on the host (see .woodpecker.yaml, SANZU_CI_DIR).
set -u
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 1
[ -n "${CI:-}" ] && cp ci/env .env
mode=${1:-check}
case "$mode" in
  check) targets="test test-enrichment-degraded test-helm test-monitoring-rules test-release test-enrichers" ;;
  suite) targets="smoke $(sed -n 's/^\(test[a-z0-9_-]*\):.*/\1/p' Makefile | sort -u | tr '\n' ' ')" ;;
  *) echo "usage: ci/run.sh check|suite" >&2; exit 2 ;;
esac
# Logs stay in the checkout: runs of other checkouts on this host share /tmp.
logs=$root/.ci-logs
mkdir -p "$logs" || exit 1
failed=""
t0=$(date +%s)
[ "$mode" = suite ] && make down >/dev/null 2>&1
for t in $targets; do
  s=$(date +%s)
  if make "$t" >"$logs/$t.log" 2>&1; then
    echo "ok   $t ($(( $(date +%s) - s ))s)"
  else
    echo "FAIL $t ($(( $(date +%s) - s ))s), last lines:"
    tail -n 30 "$logs/$t.log" | sed 's/^/     /'
    failed="$failed $t"
  fi
done
if [ "$mode" = suite ]; then
  make down >/dev/null 2>&1 || failed="$failed down"
fi
# shellcheck disable=SC2086  # one word per target
n=$(echo $targets | wc -w)
if [ -n "$failed" ]; then
  echo "ci $mode: FAILED$failed ($n targets, $(( $(date +%s) - t0 ))s)"
  exit 1
fi
echo "ci $mode: OK ($n targets, $(( $(date +%s) - t0 ))s)"
