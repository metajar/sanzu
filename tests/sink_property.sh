#!/bin/sh
# The exactly-once sink's property tests at full size, without the 4 min budget that keeps
# make test-enrichers inside go test's default timeout: the core simulation (enrichers/sink) and
# both engine adapters (build/connect, build/bento), under -race, in the pinned Go image.
# SINK_SEEDS overrides every test's seed count; SINK_STATES_SEEDS (default 3000) the states sweep's. The states sweep
# runs under -race at that size, its required-states check applies to every run of 150 seeds or more, and its broken
# variants (TestStatesBrokenVariantsFail) run too. Takes ~30-60 min.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
img=$(sed -n 's/^FROM \(golang:[^ ]*\) AS deps$/\1/p' "$root/enrichers/build/Dockerfile")
[ -n "$img" ] || { echo "sink_property: FAIL: no Go image in enrichers/build/Dockerfile" >&2; exit 1; }
docker run --rm -v "$root:/repo:ro" -v sanzu-go-cache:/cache \
  -e GOMODCACHE=/cache/mod -e GOCACHE=/cache/build -e GOTOOLCHAIN=local -e GOFLAGS=-buildvcs=false \
  -e SINK_BUDGET=0 -e SINK_SEEDS="${SINK_SEEDS:-}" -e SANZU_PROP_ITER="${SINK_STATES_SEEDS:-3000}" -e SINK_FULL_UNDER_RACE=1 \
  "$img" sh -euc '
    for m in sink build/connect build/bento; do
      cd "/repo/enrichers/$m"
      rc=0
      go test -race -count=1 -timeout 120m -v -run "TestProperty|TestBrokenVariantsFail|TestStatesBrokenVariantsFail" ./... > /tmp/out 2>&1 || rc=$?
      grep -E "^(=== RUN|--- |ok|FAIL|PASS|panic)|seeds|WARNING" /tmp/out || true
      if [ "$m" = sink ]; then
        grep -q "^--- PASS: TestStatesBrokenVariantsFail" /tmp/out || { echo "sink_property: FAIL: TestStatesBrokenVariantsFail did not run and pass" >&2; exit 1; }
        grep -q "WARNING: THE CHECK THAT EVERY REQUIRED STATE" /tmp/out && { echo "sink_property: FAIL: the required-states check did not run" >&2; exit 1; }
      fi
      [ "$rc" -eq 0 ] || { tail -40 /tmp/out; echo "sink_property: FAIL: enrichers/$m" >&2; exit 1; }
    done'
echo "sink_property: OK"
