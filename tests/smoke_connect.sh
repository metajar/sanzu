#!/bin/sh
# Connect unit acceptance (no running stack needed; everything runs in containers):
#  1. lint connect/pipeline.yaml + connect/processors/*.yaml in Redpanda Connect and Bento
#     (the Sanzu builds), and connect/dlq/replay.yaml in Connect
#  2. Connect config unit tests (connect/tests/*_test.yaml) pass in Connect and Bento
#  3. the same tests pass on fixtures freshly built by connect/tests/fixtures/gen.sh
#     (protobuf field order is not deterministic, so .bin files are not byte-compared)
#  4. deploy/docker/connect.yaml is a valid Compose fragment (with stand-ins for
#     the kafka-init / clickhouse-migrate services it depends on)
# Quiet on success; exits non-zero with a reason on failure.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
# Connect and Bento here are the Sanzu builds of this checkout (enrichers/build/):
# connect/processors/enrich_plugins.yaml needs them.
CONNECT_IMAGE=${CONNECT_IMAGE:-$("$root/tests/enrichers_images.sh" connect)}
BENTO_IMAGE=${BENTO_IMAGE:-$("$root/tests/enrichers_images.sh" bento)}
export CONNECT_IMAGE

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "smoke_connect: FAIL: $*" >&2; [ -s "$tmp/out" ] && cat "$tmp/out" >&2; exit 1; }
run() { docker run --rm -v "${dir:-$root/connect}:/connect:ro" "$@" >"$tmp/out" 2>&1; }
unit() {
  run "$CONNECT_IMAGE" test -r '/connect/processors/*.yaml' /connect/tests/... ||
    fail "unit tests in $CONNECT_IMAGE${1:-}"
  # Bento has no protobuf `decode` operator: it runs the pipeline with to_json.
  run -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" -r '/connect/processors/*.yaml' test /connect/tests/... ||
    fail "unit tests in $BENTO_IMAGE${1:-}"
  run -e SANZU_PROTOBUF_OPERATOR=to_json "$CONNECT_IMAGE" test -r '/connect/processors/*.yaml' /connect/tests/... ||
    fail "unit tests in $CONNECT_IMAGE with SANZU_PROTOBUF_OPERATOR=to_json${1:-}"
}

cd "$root"
files="/connect/pipeline.yaml"
for f in connect/processors/*.yaml; do files="$files /$f"; done

# 1. lint
run "$CONNECT_IMAGE" lint $files /connect/dlq/replay.yaml || fail "lint in $CONNECT_IMAGE"
run -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" lint $files || fail "lint in $BENTO_IMAGE"

# 2. unit tests
unit

# 3. unit tests on regenerated fixtures
cp -R "$root/connect" "$tmp/connect"
rm -f "$tmp"/connect/tests/fixtures/*.bin
connect/tests/fixtures/gen.sh "$tmp/connect/tests/fixtures" >"$tmp/out" 2>&1 || fail "fixture generation"
dir=$tmp/connect unit " (regenerated fixtures)"

# 4. compose fragment
cat >"$tmp/deps.yaml" <<'YAML'
services:
  kafka-init: { image: busybox }
  clickhouse-migrate: { image: busybox }
YAML
envf=/dev/null; [ -f "$root/.env" ] && envf="$root/.env"
docker compose --env-file "$envf" --project-directory "$root/deploy/docker" \
  -f "$root/deploy/docker/connect.yaml" -f "$tmp/deps.yaml" config -q >"$tmp/out" 2>&1 ||
  fail "deploy/docker/connect.yaml does not validate"
