#!/bin/sh
# Builds a patched copy of Redpanda Connect in OUTDIR and prints the path of a
# go.mod (OUTDIR/go.mod) that replaces the module with it:
#   go test -modfile="$(sh patches/apply.sh /tmp/x)" ./...
# Used by enrichers/build/Dockerfile and the Go tests, so that what is tested is
# what ships. The patch is pinned to one Connect version and to the exact source
# of the files it changes: anything else fails here, so an upgrade has to redo
# the pin (or drop the patch) deliberately.
set -eu
[ $# = 1 ] || { echo "usage: apply.sh OUTDIR" >&2; exit 2; }
src=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$1"
out=$(cd "$1" && pwd)
mod=github.com/redpanda-data/connect/v4
version=v4.121.0
patch=stale-tracker.patch
# sha256 of the files the patch changes, as released in $version
pins='5efc04e7461a64f5c59c8b02bc9e4454bde5b5cab6dd2c6aec5aa4cc26efc3c8  internal/impl/kafka/franz_reader_unordered.go
da31bdf9089f397999bdde6fc1b12c55e4a6c8d038daad6054483ec7ec9929bf  internal/impl/kafka/franz_reader_unordered_test.go
3dbd8215d6eedf6fa42a784e8f4cc6c2da52d6b2443ff910614e4ba570e8ac58  internal/serviceaccount/oauth2.go'
fail() { echo "apply.sh: FAIL: $*" >&2; exit 1; }
export GOFLAGS=-buildvcs=false # not the caller's -modfile
cd "$src"
got=$(go list -m -f '{{.Version}}' "$mod")
[ "$got" = "$version" ] || fail "go.mod requires $mod $got, patches/$patch is for $version"
go mod download "$mod" >&2
dir=$(go list -m -f '{{.Dir}}' "$mod")
if [ -d "$out/connect" ]; then
  chmod -R u+w "$out/connect"
  rm -rf "$out/connect"
fi
cp -R "$dir" "$out/connect"
chmod -R u+w "$out/connect" # the module cache is read-only
(cd "$out/connect" && echo "$pins" | sha256sum -c --quiet -) >&2 ||
  fail "$mod $version does not have the source patches/$patch was made for"
# The one Redpanda Enterprise file that the Apache-2.0 packages import is replaced
# by our own (patches/serviceaccount): removed, not patched, so that nothing of it
# is in this tree.
rm -f "$out/connect/internal/serviceaccount/"*.go
cp "$src/patches/serviceaccount/serviceaccount.go" "$out/connect/internal/serviceaccount/"
# the ceiling keeps git from treating a surrounding repository as the target
GIT_CEILING_DIRECTORIES="$out" git -C "$out/connect" apply "$src/patches/$patch" >&2
cp go.mod go.sum "$out/"
go mod edit -replace="$mod=$out/connect" "$out/go.mod"
echo "$out/go.mod"
