#!/bin/sh
# The exactly-once sink's property tests at full size, without the 4 min budget that keeps
# make test-enrichers inside go test's default timeout: the core simulation (enrichers/sink) and
# both engine adapters (build/connect, build/bento), under -race, in the pinned Go image.
# SINK_SEEDS overrides every test's seed count. Takes ~30-60 min.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
img=$(sed -n 's/^FROM \(golang:[^ ]*\) AS deps$/\1/p' "$root/enrichers/build/Dockerfile")
[ -n "$img" ] || { echo "sink_property: FAIL: no Go image in enrichers/build/Dockerfile" >&2; exit 1; }
docker run --rm -v "$root:/repo:ro" -v sanzu-go-cache:/cache \
  -e GOMODCACHE=/cache/mod -e GOCACHE=/cache/build -e GOTOOLCHAIN=local -e GOFLAGS=-buildvcs=false \
  -e SINK_BUDGET=0 -e SINK_SEEDS="${SINK_SEEDS:-}" -e SINK_FULL_UNDER_RACE=1 \
  "$img" sh -euc '
    for m in sink build/connect build/bento; do
      cd "/repo/enrichers/$m"
      rc=0
      go test -race -count=1 -timeout 120m -v -run "TestProperty|TestBrokenVariantsFail" ./... > /tmp/out 2>&1 || rc=$?
      grep -E "^(=== RUN|--- |ok|FAIL|PASS|panic)|seeds" /tmp/out || true
      [ "$rc" -eq 0 ] || { tail -40 /tmp/out; echo "sink_property: FAIL: enrichers/$m" >&2; exit 1; }
    done'
echo "sink_property: OK"
