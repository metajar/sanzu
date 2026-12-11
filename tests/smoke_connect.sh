#!/bin/sh
# Connect unit acceptance (no running stack needed; everything runs in containers):
#  1. lint both pipelines (connect/pipeline.yaml exactly-once, connect/pipeline-at-least-once.yaml) and
#     connect/processors/*.yaml in Redpanda Connect and Bento (the Sanzu builds, which carry sanzu_block and
#     sanzu_clickhouse), and both DLQ replay files in Connect; the two pipeline files must have the same
#     `pipeline:` section (the hot path, flow_${CONNECT_PIPELINE:native}; flow_bloblang ends with compact)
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
procs=""
for f in connect/processors/*.yaml; do procs="$procs /$f"; done
files="/connect/pipeline-at-least-once.yaml /connect/pipeline.yaml$procs"

# 1. lint
run "$CONNECT_IMAGE" lint $files /connect/dlq/replay.yaml /connect/dlq/replay-at-least-once.yaml || fail "lint in $CONNECT_IMAGE"
run -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" lint $files || fail "lint in $BENTO_IMAGE"

# 1b. exactly-once: same pipeline: section as at-least-once (they differ only in input and output). That
# section runs the hot path, flow_native or flow_bloblang (connect/processors/flow.yaml), which both end
# with `compact` (re-serializing the row, to bound memory): flow_bloblang's last step, inside sanzu_flow
# for flow_native.
section() { awk '/^pipeline:/ {p = 1; print; next} p && /^[^ \t]/ {exit} p' "$1" | sed -e :a -e '/^[[:space:]]*$/{$d;N;ba' -e '}'; }
section connect/pipeline.yaml >"$tmp/eo.section"
section connect/pipeline-at-least-once.yaml >"$tmp/al.section"
[ -s "$tmp/eo.section" ] || fail "no pipeline: section in connect/pipeline.yaml"
diff "$tmp/eo.section" "$tmp/al.section" >"$tmp/out" 2>&1 ||
  fail "the pipeline: sections of connect/pipeline.yaml and connect/pipeline-at-least-once.yaml differ"
grep -Eq '^[[:space:]]*- resource: flow_\$\{CONNECT_PIPELINE:native\}[[:space:]]*$' "$tmp/eo.section" ||
  fail "the pipeline: section does not run resource flow_\${CONNECT_PIPELINE:native}"
awk '/^  - label: flow_bloblang/ {p = 1; next} /^  - label: / {p = 0} p' connect/processors/flow.yaml >"$tmp/flow_bloblang"
grep -A1 -E '^[[:space:]]*- label: compact[[:space:]]*$' "$tmp/flow_bloblang" | grep -q "mapping: 'root = content()'" ||
  fail "flow_bloblang (connect/processors/flow.yaml) has no compact step (mapping: 'root = content()')"
# the file name Docker derives from SANZU_DELIVERY (deploy/docker/connect.yaml)
[ "$(readlink connect/pipeline-exactly-once.yaml)" = pipeline.yaml ] ||
  fail "connect/pipeline-exactly-once.yaml must be a link to pipeline.yaml"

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
for delivery in exactly-once at-least-once; do
  SANZU_DELIVERY=$delivery docker compose --env-file "$envf" --project-directory "$root/deploy/docker" \
    -f "$root/deploy/docker/connect.yaml" -f "$tmp/deps.yaml" config >"$tmp/compose.out" 2>"$tmp/out" ||
    fail "deploy/docker/connect.yaml does not validate with SANZU_DELIVERY=$delivery"
  # the pipeline file in the command exists (a link for exactly-once) and the mode reaches Connect
  grep -q -- "- /connect/pipeline-$delivery.yaml\$" "$tmp/compose.out" ||
    fail "SANZU_DELIVERY=$delivery does not select /connect/pipeline-$delivery.yaml"
  [ -e "$root/connect/pipeline-$delivery.yaml" ] || fail "connect/pipeline-$delivery.yaml does not exist"
done
