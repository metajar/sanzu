#!/bin/sh
# Kafka lag drill (make lag-drill): make Connect fall behind, stop it until Kafka deletes unread
# records, then let it catch up, and check that the operations rules and alerts say so.
# About 55 minutes. DELETES DATA on purpose: it starts with `down -v` on this checkout's compose
# project (the stack `make up` runs, like `make down`) and removes its own stack again at the end.
# Not part of the suite. Method and a recorded run: docs/benchmarks/lag-drill.md.
#
# Knobs: DRILL_RATE (flows/s, 2000), DRILL_CPUS (first Connect CPU limit when throttling, 0.4),
# DRILL_WARMUP_S (900; shorter fails, see drill.py), DRILL_KEEP=1 (leave the stack up, retention restored).
# Results: tests/lag_drill/results/<UTC>/ (timeline.txt, samples.jsonl).
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
env_arg=""
[ -f .env ] && env_arg="--env-file .env"
export LOADTEST_RATE=${DRILL_RATE:-2000}
export LOADTEST_DURATION=10800
export LOADTEST_POOL=5000
export LOADTEST_CONNECT_CPUS=4
export LOADTEST_CONNECT_MEM=2G
export DRILL_COMPOSE="docker compose $env_arg -f deploy/docker/compose.yaml -f loadtest/compose.override.yaml -f tests/lag_drill/compose.override.yaml"

python3 loadtest/gen_data.py
teardown() {
  if [ "${DRILL_KEEP:-0}" = 1 ]; then
    echo "lag-drill: DRILL_KEEP=1, stack left running with the drill overlay (down: $DRILL_COMPOSE --profile loadtest down -v)"
  else
    $DRILL_COMPOSE --profile loadtest down -v --remove-orphans >/dev/null 2>&1 || true
    echo "lag-drill: stack removed (down -v)"
  fi
}
trap teardown EXIT
trap 'exit 130' INT TERM
$DRILL_COMPOSE --profile loadtest down -v --remove-orphans >/dev/null 2>&1 || true
$DRILL_COMPOSE up -d --wait --quiet-pull
rc=0
python3 tests/lag_drill/drill.py || rc=$?
exit $rc
