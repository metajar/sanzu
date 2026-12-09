#!/bin/sh
# E1: no Redpanda Community License (RCL) code in the Connect binary, except the
# packages allow-listed below. Run in the module directory (enrichers/build/connect):
# it reads the licence header of every source file of every package the binary
# links. Used by enrichers/build/Dockerfile (stage `license`, which the image
# build goes through) and tests/enrichers_license.sh.
set -eu
# Allow-list: one "<import path> <reason>" per line. A new entry is a licensing
# decision, not a build fix.
allow='github.com/redpanda-data/connect/v4/internal/serviceaccount transitive import of the Apache-2.0 Kafka package (sasl); inert, because only Redpanda'\''s enterprise CLI, which this build does not use, initialises it'

# The two lines every RCL file header carries (licenses/rcl_header.go.txt).
rcl='^// Licensed as a Redpanda Enterprise file|^// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md'

# The pattern must still match upstream: its internal/license package is RCL.
upstream=$(go list -m -f '{{.Dir}}' github.com/redpanda-data/connect/v4)
grep -Eq "$rcl" "$upstream/internal/license/service.go" ||
  { echo "license-check: FAIL: the RCL header pattern no longer matches upstream" >&2; exit 1; }

# "<import path> <file>" for every source file of every non-standard package.
files=$(go list -deps -f '{{if not .Standard}}{{$p := .ImportPath}}{{$d := .Dir}}{{range .GoFiles}}{{$p}} {{$d}}/{{.}}{{"\n"}}{{end}}{{range .CgoFiles}}{{$p}} {{$d}}/{{.}}{{"\n"}}{{end}}{{range .SFiles}}{{$p}} {{$d}}/{{.}}{{"\n"}}{{end}}{{end}}' ./cmd/sanzu-connect | grep .)
n=$(echo "$files" | grep -c '^github.com/redpanda-data/connect/v4/' || true)
[ "$n" -ge 20 ] || { echo "license-check: FAIL: only $n Connect files listed" >&2; exit 1; }
found=$(echo "$files" | awk '{print $2}' | xargs grep -El "$rcl" || true)
pkgs=""
if [ -n "$found" ]; then
  pkgs=$(echo "$files" | awk -v found="$found" 'BEGIN { split(found, a, "\n"); for (i in a) f[a[i]] = 1 } $2 in f { print $1 }' | sort -u)
fi

fail=0
for p in $pkgs; do
  echo "$allow" | grep -q "^$p " ||
    { echo "license-check: FAIL: the binary links a Redpanda Community License package: $p" >&2; fail=1; }
done
# An entry that is no longer linked (or no longer RCL) must go.
for p in $(echo "$allow" | awk '{print $1}'); do
  echo "$pkgs" | grep -qx "$p" ||
    { echo "license-check: FAIL: allow-listed package is not a linked RCL package any more, remove it: $p" >&2; fail=1; }
done
[ "$fail" = 0 ] || exit 1
echo "license-check: OK ($(echo "$files" | grep -c .) files, $n from Connect; RCL only in the allow-listed: $(echo $pkgs))"
