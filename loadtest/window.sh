#!/bin/sh
# Max sustained flows/s, quiet-window run (design phase 3, item 2): paired, alternating reps per arm.
# Both arms are ${EO_REF:-am/lead-exactly-once} on the same image; alo = SANZU_DELIVERY=at-least-once, eo = exactly-once.
# Both arms run at the SAME Connect CPU and memory limit (WIN_MEM, default 1G) so only the delivery mode differs.
# Run from the checkout that owns this stack slot (.env). Defaults: 50,000 flows/s, 3 reps per arm, 300 s runs:
# about 11-12 min per run x 6 = ~70 min when no run is redone; the deadline stops new runs after 80 min.
# Before every run it waits (max 5 min, then counts a rejected attempt, 1 redo per slot) for host 1-min load <= 4
# with this slot's own stack down.
# Dry run: WIN_RATE=1000 WIN_DURATION=30 WIN_REPS=1 WIN_SERIES=dry WIN_MAX_LOAD=1000 loadtest/window.sh   # (WIN_MAX_LOAD only for dry runs: the real default is 4)
set -eu
cd "$(dirname "$0")/.."
# One build for both arms: the same commit (EO_REF, default am/lead-exactly-once) and the same image
# (sanzu-connect:u4-ab-<sha>); only SANZU_DELIVERY differs (alo = at-least-once, eo = exactly-once).
[ -d .arms/eo ] || git worktree add --detach .arms/eo "${EO_REF:-am/lead-exactly-once}"
git -C .arms/eo checkout -q -f --detach "$(git rev-parse "${EO_REF:-am/lead-exactly-once}")"
cp .env .arms/eo/.env; cp loadtest/report.py loadtest/fsync.py loadtest/cardinality_check.py loadtest/ab.sh loadtest/ab_summary.py loadtest/run.sh .arms/eo/loadtest/
export AB_SHARED_IMAGE=1 AB_ENV_alo="SANZU_DELIVERY=at-least-once" AB_ENV_eo="SANZU_DELIVERY=exactly-once"
export LOADTEST_RATE="${WIN_RATE:-50000}" LOADTEST_DURATION="${WIN_DURATION:-300}" LOADTEST_CONNECT_REPLICAS=2 LOADTEST_CONNECT_CPUS=5 LOADTEST_DRAIN_MAX_S="${WIN_DRAIN:-300}"
export LOADTEST_CONNECT_MEM="${WIN_MEM:-1G}" CONNECT_MEMORY_LIMIT="${WIN_MEM:-1G}"
export AB_SERIES="${WIN_SERIES:-max-50k}" AB_MAX_LOAD="${WIN_MAX_LOAD:-4}" AB_LOAD_WAIT_S=300 AB_MAX_REDO=1 AB_DEADLINE_S="${WIN_DEADLINE:-4800}" AB_ALLOW_BELOW_RATE=1
loadtest/ab.sh "${WIN_REPS:-3}" alo="$PWD/.arms/eo" eo="$PWD/.arms/eo"
python3 loadtest/ab_summary.py "$AB_SERIES" alo eo
