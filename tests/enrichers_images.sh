#!/bin/sh
# Build a Sanzu engine image from this checkout and print its id (cached builds take
# seconds). Usage: tests/enrichers_images.sh connect|bento
# The tag carries a hash of this checkout's path: with one shared tag, a build in
# another checkout on the same host retags it and Docker may drop the image whose id
# a running test holds. (The tests skip this script when CONNECT_IMAGE / BENTO_IMAGE
# are set.)
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
case "${1:-}" in
  connect | bento) ;;
  *) echo "usage: $0 connect|bento" >&2; exit 2 ;;
esac
tag=test-$(printf %s "$root" | sha256sum | cut -c1-10)
log=$(mktemp)
trap 'rm -f "$log"' EXIT
DOCKER_BUILDKIT=1 docker build -q --target "$1" -t "sanzu-$1:$tag" \
  -f "$root/enrichers/build/Dockerfile" "$root/enrichers" 2>"$log" ||
  { cat "$log" >&2; echo "enrichers_images: FAIL: building $1" >&2; exit 1; }
