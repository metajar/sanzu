#!/bin/sh
# The Connect image is built from a patched module (enrichers/build/connect/patches):
# runs our regression tests against it, checks that the licence check passes on it and
# fails on a linked Redpanda Community License file, then the upstream tests of the
# patched reader.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
cleanup() { chmod -R u+w "$tmp"; rm -rf "$tmp"; }
trap cleanup EXIT
cd "$root/enrichers/build/connect"
src_ours="$root/enrichers/build/connect/patches/serviceaccount/serviceaccount.go"
modfile=$(sh patches/apply.sh "$tmp")
go test -count=1 -modfile="$modfile" ./kafkapatch/
license() { GOFLAGS="-buildvcs=false -modfile=$modfile" sh ../license-check.sh; }
license
# The two header lines of an RCL file on a copy of OUR file (the one that is linked).
ours="$tmp/connect/internal/serviceaccount/serviceaccount.go"
{ grep -E '^// (Licensed as a Redpanda Enterprise file|https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md)' \
    "$tmp/connect/licenses/rcl_header.go.txt"; echo; cat "$ours"; } >"$tmp/marked.go"
[ "$(grep -c rcl.md "$tmp/marked.go")" = 1 ] || { echo "connect_patches: FAIL: no RCL header lines" >&2; exit 1; }
chmod u+w "$ours"; cp "$tmp/marked.go" "$ours"
if license >"$tmp/license.log" 2>&1; then
  echo "connect_patches: FAIL: license-check.sh passed with an RCL file linked" >&2; exit 1
fi
grep -q 'links a Redpanda Community License package: github.com/redpanda-data/connect/v4/internal/serviceaccount$' "$tmp/license.log" ||
  { cat "$tmp/license.log" >&2; echo "connect_patches: FAIL: license-check.sh failed for another reason" >&2; exit 1; }
cp "$src_ours" "$ours"
cd "$tmp/connect"
go test -count=1 -run '^TestUnordered' ./internal/impl/kafka
