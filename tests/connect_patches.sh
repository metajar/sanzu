#!/bin/sh
# The Connect image is built from a patched module (enrichers/build/connect/patches):
# runs our regression test against it, then the upstream tests of the patched reader.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
cleanup() { chmod -R u+w "$tmp"; rm -rf "$tmp"; }
trap cleanup EXIT
cd "$root/enrichers/build/connect"
modfile=$(sh patches/apply.sh "$tmp")
go test -count=1 -modfile="$modfile" ./kafkapatch/
cd "$tmp/connect"
go test -count=1 -run '^TestUnordered' ./internal/impl/kafka
