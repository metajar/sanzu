#!/bin/sh
# The exactly-once sink's property tests at full size, without the 4 min budget that keeps
# make test-enrichers inside go test's default timeout: the core simulation (enrichers/sink) and
# both engine adapters (build/connect, build/bento), under -race, in the pinned Go image.
# SINK_CPUS limits the cores. SINK_SEEDS overrides the sweeps' seed count; SINK_STATES_SEEDS (default 3000) the states sweep's. The states sweep
# runs under -race at that size, its required-states check applies to every run of 150 seeds or more, and its broken
# variants (TestStatesBrokenVariantsFail) run too. Takes ~30-60 min.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
img=$(sed -n 's/^FROM \(golang:[^ ]*\) AS deps$/\1/p' "$root/enrichers/build/Dockerfile")
[ -n "$img" ] || { echo "sink_property: FAIL: no Go image in enrichers/build/Dockerfile" >&2; exit 1; }
docker run --rm ${SINK_CPUS:+--cpus="$SINK_CPUS" -e GOMAXPROCS="$SINK_CPUS"} -v "$root:/repo:ro" -v sanzu-go-cache:/cache \
  -e GOMODCACHE=/cache/mod -e GOCACHE=/cache/build -e GOTOOLCHAIN=local -e GOFLAGS=-buildvcs=false \
  -e SINK_BUDGET=0 -e SINK_SEEDS="${SINK_SEEDS:-}" -e SANZU_PROP_ITER="${SINK_STATES_SEEDS:-3000}" -e SINK_FULL_UNDER_RACE=1 \
  "$img" sh -euc '
    # The broken variants first: a sweep that does not see a broken sink proves nothing with 0 failures.
    cd /repo/enrichers/sink
    rc=0
    # without -race and at their own seed counts: this step counts catches, the sweeps below look for races
    SINK_SEEDS= SANZU_MEASURE_VARIANTS=1 go test -count=1 -timeout 180m -v -run "BrokenVariantsFail" . > /tmp/outv 2>&1 || rc=$?
    grep -E "^(--- |ok|FAIL|PASS|panic)|caught by|seeds sent" /tmp/outv || true
    [ "$rc" -eq 0 ] && grep -q "^--- PASS: TestStatesBrokenVariantsFail" /tmp/outv || { tail -40 /tmp/outv; echo "sink_property: FAIL: a broken variant is not caught often enough; no sweep was run" >&2; exit 1; }
    for m in sink build/connect build/bento; do
      cd "/repo/enrichers/$m"
      rc=0
      # Pass (a), the gate: raw parts survive every crash (SANZU_DISK_LOSS=rollups), 0 failures allowed.
      SANZU_DISK_LOSS=rollups go test -race -count=1 -timeout 120m -v -run "TestProperty" ./... > /tmp/out 2>&1 || rc=$?
      grep -E "^(=== RUN|--- |ok|FAIL|PASS|panic)|seeds|WARNING|caught by" /tmp/out || true
      [ "$rc" -eq 0 ] || { tail -40 /tmp/out; echo "sink_property: FAIL: enrichers/$m (pass a: raw parts kept)" >&2; exit 1; }
      if [ "$m" = sink ]; then
        grep -q "WARNING: THE CHECK THAT EVERY REQUIRED STATE" /tmp/out && { echo "sink_property: FAIL: the required-states check did not run" >&2; exit 1; }
        # Pass (b): raw loss on (the default). A power cut can take a raw part that was not fsynced: a documented limit
        # (docs/delivery.md), so a failing seed is allowed only if it passes 200 runs with raw parts kept. Nothing is
        # retried silently: the seeds and both counts are printed.
        rc=0
        go test -race -count=1 -timeout 120m -v -run "TestPropertyStates$" ./... > /tmp/outb 2>&1 || rc=$?
        grep -E "seeds in|WARNING|failing seeds" /tmp/outb || true
        if [ "$rc" -ne 0 ]; then
          fails=$(sed -n "s/.*failing seeds: \[\(.*\)\].*/\1/p" /tmp/outb | head -1)
          [ -n "$fails" ] || { tail -40 /tmp/outb; echo "sink_property: FAIL: enrichers/sink (pass b: failed without a failing seed list)" >&2; exit 1; }
          echo "sink_property: pass b: raw loss on: failing seeds: $fails"
          bad=0
          for sd in $fails; do
            SANZU_DISK_LOSS=rollups SANZU_PROP_SEED=$sd SANZU_PROP_ITER=200 go test -race -count=1 -timeout 120m -v -run "TestPropertyStates$" . > /tmp/outc 2>&1 || true
            n=$(sed -n "s/.* seeds in .*, \([0-9][0-9]*\) failed.*/\1/p" /tmp/outc | head -1)
            echo "sink_property: seed $sd: with raw parts kept, $n of 200 runs failed (0 = the power-cut class)"
            [ "$n" = 0 ] || bad=1
          done
          [ "$bad" -eq 0 ] || { echo "sink_property: FAIL: a seed fails with raw parts kept (not the power-cut class)" >&2; exit 1; }
        else
          echo "sink_property: pass b: raw loss on: no failing seed"
        fi
      fi
    done'
echo "sink_property: OK"
