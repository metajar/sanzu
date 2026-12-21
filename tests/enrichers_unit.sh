#!/bin/sh
# Go checks of the enricher modules in the pinned Go image (only Docker needed):
# go.mod/go.sum tidy, go vet, go test -race for the SDK module (enrichers/) and
# the exactly-once sink (enrichers/sink) and the two engine modules (enrichers/build/connect,
# enrichers/build/bento) and the licence tool (enrichers/licences); the property tests stop seeding after 4 min (SINK_BUDGET; full run:
# make test-sink-property); then
# `sanzu-enrich gen --check` (generated files in step with the enrichers).
# Module and build caches are kept in the Docker volume sanzu-go-cache.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
img=$(sed -n 's/^FROM \(golang:[^ ]*\) AS deps$/\1/p' "$root/enrichers/build/Dockerfile")
[ -n "$img" ] || { echo "enrichers_unit: FAIL: no Go image in enrichers/build/Dockerfile" >&2; exit 1; }
docker run --rm -v "$root:/repo:ro" -v sanzu-go-cache:/cache \
  -e GOMODCACHE=/cache/mod -e GOCACHE=/cache/build -e GOTOOLCHAIN=local -e GOFLAGS=-buildvcs=false \
  "$img" sh -euc '
    for m in . sink build/connect build/bento licences; do
      cd "/repo/enrichers/$m"
      go mod tidy -diff || { echo "enrichers_unit: FAIL: enrichers/$m: go.mod/go.sum not tidy" >&2; exit 1; }
      # build/connect is checked against the patched Connect module the image is built from
      flags=$GOFLAGS
      if [ "$m" = build/connect ]; then
        modfile=$(sh patches/apply.sh /tmp/sanzu-mod)
        flags="$flags -modfile=$modfile"
      fi
      GOFLAGS="$flags" go vet ./...
      # -timeout: the sink package alone needs more than the 10 minutes of go test under -race (gate row R1, 2026-12-19)
      GOFLAGS="$flags" go test -race -count=1 -timeout 60m ./...
      if [ "$m" = build/connect ]; then
        (cd /tmp/sanzu-mod/connect && go test -count=1 -run "^TestUnordered" ./internal/impl/kafka)
      fi
    done
    cd /repo/enrichers && go run ./cmd/sanzu-enrich gen --check'
