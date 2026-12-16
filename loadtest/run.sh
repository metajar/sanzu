#!/bin/sh
# Load test B (PRD T5): `make bench-loadtest`. Builds the bench fleet data, starts the
# stack with loadtest/compose.override.yaml, runs the loader, prints the report
# (loadtest/report.py), then tears the stack down with volumes unless LOADTEST_KEEP=1.
# Knobs: loadtest/README.md. Exit status = report.py's (1 below rate or above 0.1 % loss).
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
export LOADTEST_RATE=${LOADTEST_RATE:-50000}
export LOADTEST_DURATION=${LOADTEST_DURATION:-600}
env_arg=""
[ -f .env ] && env_arg="--env-file .env"
export LOADTEST_COMPOSE="docker compose $env_arg -f deploy/docker/compose.yaml -f loadtest/compose.override.yaml"
if [ "${LOADTEST_ENRICHERS:-0}" = 1 ]; then
  export LOADTEST_COMPOSE="docker compose $env_arg -f deploy/docker/compose.yaml -f deploy/docker/enrichers-demo.yaml -f loadtest/compose.override.yaml -f loadtest/enrichers.override.yaml"
fi

# fsync settings of the six tables an INSERT writes (loadtest/fsync.py): 0 nothing changed, 1, 2
export LOADTEST_FSYNC=${LOADTEST_FSYNC:-0}
python3 loadtest/fsync.py check

python3 loadtest/gen_data.py
python3 loadtest/enrichers_seed.py customers loadtest/data/src loadtest/data/gen/customers.csv
loadtest/check_record.sh
teardown() {
  if [ "${LOADTEST_KEEP:-0}" = 1 ]; then
    echo "bench-loadtest: LOADTEST_KEEP=1, stack left running (down: $LOADTEST_COMPOSE --profile loadtest down -v --remove-orphans)"
  else
    $LOADTEST_COMPOSE --profile loadtest down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap teardown EXIT
trap 'exit 130' INT TERM
# fresh stack: the loader topic, consumer group and tables start empty
$LOADTEST_COMPOSE --profile loadtest down -v --remove-orphans >/dev/null 2>&1 || true
# --build: the sanzu-connect:<VERSION> tag is shared by every checkout on a host, so never reuse it
# LOADTEST_BUILD_FLAG="" (set by ab.sh for the second arm of a shared-image pair): use the image the first arm built
$LOADTEST_COMPOSE up -d --wait --quiet-pull ${LOADTEST_BUILD_FLAG---build}
# set and read back on every replica; a failure ends the run here, without a report
python3 loadtest/fsync.py apply
rc=0
python3 loadtest/report.py || rc=$?
exit $rc
