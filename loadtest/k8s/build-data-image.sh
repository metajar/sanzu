#!/usr/bin/env bash
# Package the bench fleet enrichment data (out/gen, from prepare.sh) as an image for the
# Connect pods' image volume (values-bench.yaml), and push it. Runs on the workstation that
# built the Connect image (Docker), not on the cluster.
#
#   loadtest/k8s/build-data-image.sh <registry>/sanzu-bench-data:<tag> [--no-push]
set -euo pipefail
. "$(dirname "$0")/lib.sh"
ref=${1:-}; [ -n "$ref" ] && [ "$ref" != "-h" ] && [ "$ref" != "--help" ] || { sed -n '2,7p' "$0"; exit 2; }
[ -f "$K8S_DIR/out/gen/interfaces.blobl" ] || die "run loadtest/k8s/prepare.sh first (out/gen is missing)"
ctx=$(mktemp -d); trap 'rm -rf "$ctx"' EXIT
cp -r "$K8S_DIR/out/gen" "$ctx/gen"; cp "$K8S_DIR/data-image/Dockerfile" "$ctx/"
docker build -t "$ref" "$ctx"
[ "${2:-}" = "--no-push" ] || docker push "$ref"
echo "data image: $ref  (helm: --set connect.dataVolume.image.reference=$ref)"
