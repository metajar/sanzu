#!/bin/sh
# E1: no Redpanda Community License (RCL) code in the Connect binary. Run in the
# module directory (enrichers/build/connect) after `go mod vendor`: it reads the
# licence header of every source file of every package the binary links.
# Used by enrichers/build/Dockerfile (stage `license`) and tests/enrichers_license.sh.
set -eu
# The two lines every RCL file header carries (licenses/rcl_header.go.txt).
rcl='^// Licensed as a Redpanda Enterprise file|^// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md'

# The pattern must still match upstream: its internal/license package is RCL.
upstream=$(GOFLAGS=-mod=mod go list -m -f '{{.Dir}}' github.com/redpanda-data/connect/v4)
grep -Eq "$rcl" "$upstream/internal/license/service.go" ||
  { echo "license-check: FAIL: the RCL header pattern no longer matches upstream" >&2; exit 1; }

files=$(go list -mod=vendor -deps -f '{{$d := .Dir}}{{if not .Standard}}{{range .GoFiles}}{{$d}}/{{.}}{{"\n"}}{{end}}{{range .CgoFiles}}{{$d}}/{{.}}{{"\n"}}{{end}}{{range .SFiles}}{{$d}}/{{.}}{{"\n"}}{{end}}{{end}}' ./cmd/sanzu-connect)
n=$(echo "$files" | grep -c 'redpanda-data/connect/v4/' || true)
[ "$n" -ge 20 ] || { echo "license-check: FAIL: only $n Connect files listed" >&2; exit 1; }
bad=$(echo "$files" | grep . | xargs grep -El "$rcl" || true)
if [ -n "$bad" ]; then
  echo "license-check: FAIL: the binary would link Redpanda Community License files:" >&2
  echo "$bad" | sed 's|^.*/vendor/|  |' >&2
  exit 1
fi
echo "license-check: OK ($(echo "$files" | grep -c .) files, $n from Connect, none under the RCL)"
