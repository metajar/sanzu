#!/bin/sh
# Max sustained flows/s, quiet-window run (design phase 3, item 2): 3 paired, alternating reps per arm at a 50,000
# flows/s target. Arm alo = orch/sanzu 164325c (at-least-once); arm eo = am/lead-exactly-once (exactly-once default).
# Run from the checkout that owns this stack slot (.env). Expected wall time: about 11-12 min per run x 6 = ~70 min
# when no run is redone; the deadline stops new runs after 80 min, so the whole thing ends inside 1.5 h.
# Before every run it waits (max 5 min, then counts a rejected attempt, 1 redo per slot) for host 1-min load <= 4
# with this slot's own stack down.
set -eu
cd "$(dirname "$0")/.."
[ -d .arms/alo ] || git worktree add --detach .arms/alo 164325c
[ -d .arms/eo ] || git worktree add --detach .arms/eo "${EO_REF:-am/lead-exactly-once}"
for d in alo eo; do cp .env .arms/$d/.env; cp loadtest/report.py loadtest/ab.sh .arms/$d/loadtest/; done
export LOADTEST_RATE=50000 LOADTEST_DURATION=300 LOADTEST_CONNECT_REPLICAS=2 LOADTEST_CONNECT_CPUS=5 LOADTEST_DRAIN_MAX_S=300
export AB_SERIES=max-50k AB_MAX_LOAD=4 AB_LOAD_WAIT_S=300 AB_MAX_REDO=1 AB_DEADLINE_S=4800 AB_ALLOW_BELOW_RATE=1
loadtest/ab.sh 3 alo="$PWD/.arms/alo" eo="$PWD/.arms/eo"
python3 loadtest/ab_summary.py max-50k alo eo
