#!/bin/sh
# Builds a patched copy of Redpanda Connect in OUTDIR and prints the path of a
# go.mod (OUTDIR/go.mod) that replaces the module with it:
#   go test -modfile="$(sh patches/apply.sh /tmp/x)" ./...
# Used by enrichers/build/Dockerfile and the Go tests, so that what is tested is
# what ships. The one change is pinned to one Connect version and to the exact
# source of the file it replaces: anything else fails here, so an upgrade has to
# redo the pin deliberately.
set -eu
[ $# = 1 ] || { echo "usage: apply.sh OUTDIR" >&2; exit 2; }
src=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$1"
out=$(cd "$1" && pwd)
mod=github.com/redpanda-data/connect/v4
version=v4.124.0
# sha256 of the file we replace, as released in $version
pins='3dbd8215d6eedf6fa42a784e8f4cc6c2da52d6b2443ff910614e4ba570e8ac58  internal/serviceaccount/oauth2.go'
fail() { echo "apply.sh: FAIL: $*" >&2; exit 1; }
export GOFLAGS=-buildvcs=false # not the caller's -modfile
cd "$src"
got=$(go list -m -f '{{.Version}}' "$mod")
[ "$got" = "$version" ] || fail "go.mod requires $mod $got, patches/apply.sh is for $version"
go mod download "$mod" >&2
dir=$(go list -m -f '{{.Dir}}' "$mod")
if [ -d "$out/connect" ]; then
  chmod -R u+w "$out/connect"
  rm -rf "$out/connect"
fi
cp -R "$dir" "$out/connect"
chmod -R u+w "$out/connect" # the module cache is read-only
(cd "$out/connect" && echo "$pins" | sha256sum -c --quiet -) >&2 ||
  fail "$mod $version does not have the source patches/apply.sh was made for"
# The one Redpanda Enterprise file that the Apache-2.0 packages import is replaced
# by our own (patches/serviceaccount): removed, not patched, so that nothing of it
# is in this tree.
rm -f "$out/connect/internal/serviceaccount/"*.go
cp "$src/patches/serviceaccount/serviceaccount.go" "$out/connect/internal/serviceaccount/"
cp go.mod go.sum "$out/"
go mod edit -replace="$mod=$out/connect" "$out/go.mod"
echo "$out/go.mod"
