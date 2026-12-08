#!/bin/sh
# Build a Sanzu engine image from this checkout and print its id (cached builds take
# seconds). Usage: tests/enrichers_images.sh connect|bento
# The test scripts run the id, not the tag, so a build in another checkout on the
# same host cannot change what they test.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
case "${1:-}" in
  connect | bento) ;;
  *) echo "usage: $0 connect|bento" >&2; exit 2 ;;
esac
log=$(mktemp)
trap 'rm -f "$log"' EXIT
DOCKER_BUILDKIT=1 docker build -q --target "$1" -t "sanzu-$1:test" \
  -f "$root/enrichers/build/Dockerfile" "$root/enrichers" 2>"$log" ||
  { cat "$log" >&2; echo "enrichers_images: FAIL: building $1" >&2; exit 1; }
