#!/bin/sh
# Connect unit acceptance (no running stack needed; everything runs in containers):
#  1. lint connect/pipeline-at-least-once.yaml + connect/processors/*.yaml in Redpanda Connect and Bento;
#     the exactly-once connect/pipeline.yaml needs the Sanzu build (sanzu_block, sanzu_clickhouse): it is
#     linted in it when the image exists (SANZU_CONNECT_IMAGE, SANZU_BENTO_IMAGE; said out loud
#     when not), and always with those two components swapped for stock stand-ins, which checks
#     everything else in it; the two files must have the same `pipeline:` section
#  2. Connect config unit tests (connect/tests/*_test.yaml) pass in Connect and Bento
#  3. the same tests pass on fixtures freshly built by connect/tests/fixtures/gen.sh
#     (protobuf field order is not deterministic, so .bin files are not byte-compared)
#  4. deploy/docker/connect.yaml is a valid Compose fragment (with stand-ins for
#     the kafka-init / clickhouse-migrate services it depends on)
# Quiet on success; exits non-zero with a reason on failure.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
CONNECT_IMAGE=${CONNECT_IMAGE:-redpandadata/connect:4.121.0}
BENTO_IMAGE=${BENTO_IMAGE:-ghcr.io/warpstreamlabs/bento:1.23.0}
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
files="/connect/pipeline-at-least-once.yaml$procs"

# 1. lint
run "$CONNECT_IMAGE" lint $files || fail "lint in $CONNECT_IMAGE"
run -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" lint $files || fail "lint in $BENTO_IMAGE"

# 1b. exactly-once: same pipeline: section as at-least-once (they differ only in input and output)
section() { awk '/^pipeline:/ {p = 1; print; next} p && /^[^ \t]/ {exit} p' "$1" | sed -e :a -e '/^[[:space:]]*$/{$d;N;ba' -e '}'; }
section connect/pipeline.yaml >"$tmp/eo.section"
section connect/pipeline-at-least-once.yaml >"$tmp/al.section"
[ -s "$tmp/eo.section" ] || fail "no pipeline: section in connect/pipeline.yaml"
diff "$tmp/eo.section" "$tmp/al.section" >"$tmp/out" 2>&1 ||
  fail "the pipeline: sections of connect/pipeline.yaml and connect/pipeline-at-least-once.yaml differ"
# the file name Docker derives from SANZU_DELIVERY (deploy/docker/connect.yaml)
[ "$(readlink connect/pipeline-exactly-once.yaml)" = pipeline.yaml ] ||
  fail "connect/pipeline-exactly-once.yaml must be a link to pipeline.yaml"

# 1c. exactly-once with stock stand-ins for the two Sanzu components
python3 - connect/pipeline.yaml "$tmp/stub-pipeline.yaml" 1 <<'PY' || fail "cannot build the stand-in pipeline"
import re, sys
src = open(sys.argv[1]).read()
want_block = int(sys.argv[3])
# input processor: sanzu_block + its topic line -> a mapping that does nothing
src, n1 = re.subn(r"(?m)^(\s*)- sanzu_block:\n\1    topic: .*$", r"\1- mapping: 'root = this'", src)
n1 = n1 if want_block else 1
# output: the sanzu_clickhouse mapping (until the next line indented no deeper) -> a stock output
src, n2 = re.subn(r"(?m)^(\s*)sanzu_clickhouse:\n(?:\1  .*\n)+", r"\1reject: stand-in for sanzu_clickhouse\n", src)
if (n1, n2) != (1, 1):
    sys.exit("expected one sanzu_block and one sanzu_clickhouse, replaced %d and %d" % (n1, n2))
open(sys.argv[2], "w").write(src)
PY
cp -R "$root/connect" "$tmp/stub"
cp "$tmp/stub-pipeline.yaml" "$tmp/stub/pipeline.yaml"
python3 - connect/dlq/replay.yaml "$tmp/stub/dlq/replay.yaml" 0 <<'PY' || fail "cannot build the stand-in DLQ replay"
import re, sys
src = open(sys.argv[1]).read()
src, n = re.subn(r"(?m)^(\s*)sanzu_clickhouse:\n(?:\1  .*\n)+", r"\1reject: stand-in for sanzu_clickhouse\n", src)
if n != 1:
    sys.exit("expected one sanzu_clickhouse, replaced %d" % n)
open(sys.argv[2], "w").write(src)
PY
dir=$tmp/stub run "$CONNECT_IMAGE" lint /connect/pipeline.yaml /connect/dlq/replay.yaml $procs ||
  fail "lint of the exactly-once pipeline and DLQ replay with stand-in components in $CONNECT_IMAGE"
run "$CONNECT_IMAGE" lint /connect/dlq/replay-at-least-once.yaml || fail "lint of connect/dlq/replay-at-least-once.yaml in $CONNECT_IMAGE"
dir=$tmp/stub run -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" lint /connect/pipeline.yaml $procs || fail "lint of the exactly-once pipeline with stand-in components in $BENTO_IMAGE"

# 1d. exactly-once in the real Sanzu builds, once they exist
SANZU_CONNECT_IMAGE=${SANZU_CONNECT_IMAGE:-sanzu-connect:dev}
SANZU_BENTO_IMAGE=${SANZU_BENTO_IMAGE:-sanzu-bento:dev}
# has_components IMAGE: the image knows both Sanzu components (an older Sanzu build, with only the
# enrichment processors, does not)
has_components() {
  docker image inspect "$1" >/dev/null 2>&1 &&
    docker run --rm "$1" list processors 2>/dev/null | grep -Eq '^ *- sanzu_block$' &&
    docker run --rm "$1" list outputs 2>/dev/null | grep -Eq '^ *- sanzu_clickhouse$'
}
if has_components "$SANZU_CONNECT_IMAGE"; then
  run "$SANZU_CONNECT_IMAGE" lint /connect/pipeline.yaml /connect/dlq/replay.yaml $procs ||
    fail "lint of connect/pipeline.yaml and connect/dlq/replay.yaml in $SANZU_CONNECT_IMAGE"
else
  echo "smoke_connect: SKIPPED lint of connect/pipeline.yaml in the Sanzu Connect build: no image $SANZU_CONNECT_IMAGE with sanzu_block and sanzu_clickhouse" >&2
fi
if has_components "$SANZU_BENTO_IMAGE"; then
  run -e SANZU_PROTOBUF_OPERATOR=to_json "$SANZU_BENTO_IMAGE" lint /connect/pipeline.yaml $procs ||
    fail "lint of connect/pipeline.yaml in $SANZU_BENTO_IMAGE"
else
  echo "smoke_connect: SKIPPED lint of connect/pipeline.yaml in the Sanzu Bento build: no image $SANZU_BENTO_IMAGE with sanzu_block and sanzu_clickhouse" >&2
fi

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
