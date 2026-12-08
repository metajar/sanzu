#!/bin/sh
# E1: the Sanzu Connect binary links no Redpanda Community License code beyond
# the allow-list in enrichers/build/license-check.sh. Runs the image build's
# `license` stage; the image cannot be built if it fails.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
log=$(mktemp)
trap 'rm -f "$log"' EXIT
DOCKER_BUILDKIT=1 docker build --target license -f "$root/enrichers/build/Dockerfile" "$root/enrichers" >"$log" 2>&1 ||
  { tail -30 "$log" >&2; echo "enrichers_license: FAIL" >&2; exit 1; }
