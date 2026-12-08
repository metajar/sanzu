#!/bin/sh
# Regenerate connect/tests/fixtures/*.bin inside the pinned Connect image.
# Usage: connect/tests/fixtures/gen.sh [OUT_DIR]   (default: in place)
set -eu
root=$(cd "$(dirname "$0")/../../.." && pwd)
image=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
out=${1:-$root/connect/tests/fixtures}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/connect/tests"
cp -R "$root/connect/proto" "$work/connect/proto"
cp -R "$root/connect/tests/fixtures" "$work/connect/tests/fixtures"
rm -f "$work"/connect/tests/fixtures/*.bin
docker run --rm --user "$(id -u):$(id -g)" -v "$work/connect:/connect" "$image" \
  run /connect/tests/fixtures/gen.yaml >/dev/null
mkdir -p "$out"
cp "$work"/connect/tests/fixtures/*.bin "$out/"
