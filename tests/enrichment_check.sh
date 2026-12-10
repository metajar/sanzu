#!/bin/sh
# Enrichment checks that need no running stack (everything else runs in containers):
#  1. connect/data/build --check: connect/data/gen/ is in sync with its sources
#  2. python unit tests of the data tools (connect/data/tools/test_*.py)
#  3. tests/enrichment_mmdb.sh (mmdb writer read back by Connect and Bento)
#  4. N1 independence: for each enrich_<name> processor, in a temp copy of connect/
#     remove its `resource:` line from pipeline.yaml, its processors/<name>.yaml,
#     its enrich_<name>_test.yaml and harness; then in Connect and Bento
#       - lint pipeline.yaml + the remaining processors,
#       - run the remaining enrich_* unit tests,
#       - run the whole pipeline on every connect/tests/fixtures/*.bin and require
#         one row per record: not errored, all 43 columns, the removed processor's
#         columns left empty and its name absent from enrich_missing.
#     (pipeline_test.yaml is left out: its exact expectations include the removed
#     processor's columns.)
# Quiet on success; exits non-zero with a reason on failure.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
# Connect and Bento here are the Sanzu builds of this checkout (enrichers/build/):
# connect/processors/enrich_plugins.yaml needs them.
CONNECT_IMAGE=${CONNECT_IMAGE:-$("$root/tests/enrichers_images.sh" connect)}
BENTO_IMAGE=${BENTO_IMAGE:-$("$root/tests/enrichers_images.sh" bento)}
export CONNECT_IMAGE BENTO_IMAGE

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "enrichment_check: FAIL: $*" >&2; [ -s "$tmp/out" ] && cat "$tmp/out" >&2; exit 1; }
run() { docker run --rm -v "$dir:/connect:ro" "$@" >"$tmp/out" 2>&1; }

cd "$root"

# 1. generated data in sync
connect/data/build --check >"$tmp/out" 2>&1 || fail "connect/data/build --check (run connect/data/build)"

# 2. data tool unit tests
python3 -m unittest connect/data/tools/test_*.py >"$tmp/out" 2>&1 || fail "connect/data/tools unit tests"

# 3. mmdb writer against the stock readers
tests/enrichment_mmdb.sh >"$tmp/out" 2>&1 || fail "tests/enrichment_mmdb.sh"

# 4. N1: every processor can be removed without breaking the others
# columns each processor fills (Bloblang check that they stayed empty)
empty_cols() {
  case $1 in
    exporter)  echo 'this.exporter_name == "" && this.exporter_site == "" && this.exporter_role == ""' ;;
    interface) echo 'this.in_if_name == "" && this.out_if_name == "" && this.in_if_speed == 0 && this.out_if_speed == 0' ;;
    geoip)     echo 'this.src_country == "" && this.dst_country == ""' ;;
    prefix)    echo 'this.src_net_name == "" && this.dst_net_name == ""' ;;
    *)         echo 'true' ;;
  esac
}

names=""
for f in connect/processors/*.yaml; do names="$names $(basename "$f" .yaml)"; done
[ -n "$names" ] || fail "no processors in connect/processors"

for file in $names; do
  name=${file#enrich_}  # processors/enrich_plugins.yaml holds enrich_plugins
  dir=$tmp/n1-$name
  cp -R "$root/connect" "$dir"
  pl=$dir/pipeline.yaml
  grep -Eq "^[[:space:]]*- resource: enrich_${name}[[:space:]]*$" "$pl" ||
    fail "connect/pipeline.yaml has no '- resource: enrich_$name' line"
  sed -E -i "/^[[:space:]]*- resource: enrich_${name}[[:space:]]*$/d" "$pl"
  # both delivery files carry the same pipeline: section; the lint below reads the at-least-once one,
  # the unit tests read pipeline.yaml
  sed -E -i "/^[[:space:]]*- resource: enrich_${name}[[:space:]]*$/d" "$dir/pipeline-at-least-once.yaml"
  rm -f "$dir/processors/$file.yaml" "$dir/tests/enrich_${name}_test.yaml" \
    "$dir/tests/harness/$name.yaml" "$dir/tests/pipeline_test.yaml"

  files="/connect/pipeline-at-least-once.yaml"
  for f in "$dir"/processors/*.yaml; do
    [ -e "$f" ] && files="$files /connect/processors/$(basename "$f")"
  done

  # one test per fixture record through the full pipeline
  check="!errored() && this.keys().length() == 43 && !this.enrich_missing.contains(\"$name\") && $(empty_cols "$name")"
  {
    echo "tests:"
    for b in "$dir"/tests/fixtures/*.bin; do
      cat <<EOF
  - name: "N1 without enrich_$name: $(basename "$b")"
    target_processors: '../pipeline.yaml#/pipeline/processors'
    input_batch:
      - file_content: ./fixtures/$(basename "$b")
    output_batches:
      - - bloblang: '$check'
EOF
    done
  } >"$dir/tests/n1_fixtures_test.yaml"

  # shellcheck disable=SC2086  # word splitting intended
  run "$CONNECT_IMAGE" lint $files || fail "lint without enrich_$name in $CONNECT_IMAGE"
  # shellcheck disable=SC2086
  run -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" lint $files || fail "lint without enrich_$name in $BENTO_IMAGE"
  run "$CONNECT_IMAGE" test -r '/connect/processors/*.yaml' /connect/tests/... ||
    fail "tests without enrich_$name in $CONNECT_IMAGE"
  run -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" -r '/connect/processors/*.yaml' test /connect/tests/... ||
    fail "tests without enrich_$name in $BENTO_IMAGE"
  rm -rf "$dir"
done
