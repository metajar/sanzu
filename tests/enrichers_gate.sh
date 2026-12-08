#!/bin/sh
# Hit-path gate (design 4.5; enrichers/build/connect/engine/gate_test.go): the
# sanzu_enrichers processor costs at most 3 µs/flow more than a Bloblang literal
# map writing the same columns. Prints both figures. Runs in the pinned Go image,
# about 30 s; the best of 5 interleaved runs, so other load matters little.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
img=$(sed -n 's/^FROM \(golang:[^ ]*\) AS deps$/\1/p' "$root/enrichers/build/Dockerfile")
out=$(mktemp)
trap 'rm -f "$out"' EXIT
docker run --rm -v "$root:/repo:ro" -v sanzu-go-cache:/cache -w /repo/enrichers/build/connect \
  -e GOMODCACHE=/cache/mod -e GOCACHE=/cache/build -e GOTOOLCHAIN=local -e GOFLAGS=-buildvcs=false \
  -e SANZU_GATE=1 "$img" go test -count=1 -run '^TestHitPathGate$' -v ./engine/ >"$out" 2>&1 ||
  { cat "$out" >&2; echo "enrichers_gate: FAIL" >&2; exit 1; }
grep '^hit path' "$out" || { cat "$out" >&2; echo "enrichers_gate: FAIL: the gate did not run" >&2; exit 1; }
echo "load: $(cut -d' ' -f1-3 /proc/loadavg) on $(nproc) CPUs"
