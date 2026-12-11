#!/bin/sh
# Enrichment checks that need no running stack (everything else runs in containers):
#  1. connect/data/build --check: connect/data/gen/ is in sync with its sources
#  2. python unit tests of the data tools (connect/data/tools/test_*.py)
#  3. tests/enrichment_mmdb.sh (mmdb writer read back by Connect and Bento)
#  4. N1 independence: for each enrich_<name> processor, in a temp copy of connect/
#     remove its `resource:` lines from processors/flow.yaml (the hot path, both forms),
#     its processors/<name>.yaml, its enrich_<name>_test.yaml and harness; then in Connect
#     and Bento, with CONNECT_PIPELINE=native and =bloblang
#       - lint pipeline.yaml + the remaining processors,
#       - run the remaining enrich_* unit tests,
#       - run the whole pipeline on every connect/tests/fixtures/*.bin and require
#         one row per record: not errored, all 43 columns, the removed processor's
#         columns left empty and its name absent from enrich_missing.
#     (pipeline_test.yaml and flow_forms_test.yaml are left out: their exact expectations
#     include the removed processor's columns.)
# Quiet on success; exits non-zero with a reason on failure.
set -eu
root=${ROOT:-$(cd "$(dirname "$0")/.." && pwd)}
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
  # both forms of the hot path, not a processor of its own
  [ "$file" = flow ] && continue
  name=${file#enrich_}  # processors/enrich_plugins.yaml holds enrich_plugins
  dir=$tmp/n1-$name
  cp -R "$root/connect" "$dir"
  # the resource lines live in flow.yaml (flow_bloblang's try; enrich_plugins also in flow_native)
  pl=$dir/processors/flow.yaml
  grep -Eq "^[[:space:]]*- resource: enrich_${name}[[:space:]]*$" "$pl" ||
    fail "connect/processors/flow.yaml has no '- resource: enrich_$name' line"
  sed -E -i "/^[[:space:]]*- resource: enrich_${name}[[:space:]]*$/d" "$pl"
  # an emptied list must be written out (flow.yaml says so)
  [ "$name" != plugins ] || sed -E -i 's/^([[:space:]]*)plugins:[[:space:]]*$/\1plugins: []/' "$pl"
  rm -f "$dir/processors/$file.yaml" "$dir/tests/enrich_${name}_test.yaml" \
    "$dir/tests/harness/$name.yaml" "$dir/tests/pipeline_test.yaml" "$dir/tests/flow_forms_test.yaml"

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

  for form in native bloblang; do
    # shellcheck disable=SC2086  # word splitting intended
    run -e CONNECT_PIPELINE=$form "$CONNECT_IMAGE" lint $files ||
      fail "lint without enrich_$name in $CONNECT_IMAGE (CONNECT_PIPELINE=$form)"
    # shellcheck disable=SC2086
    run -e CONNECT_PIPELINE=$form -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" lint $files ||
      fail "lint without enrich_$name in $BENTO_IMAGE (CONNECT_PIPELINE=$form)"
    run -e CONNECT_PIPELINE=$form "$CONNECT_IMAGE" test -r '/connect/processors/*.yaml' /connect/tests/... ||
      fail "tests without enrich_$name in $CONNECT_IMAGE (CONNECT_PIPELINE=$form)"
    run -e CONNECT_PIPELINE=$form -e SANZU_PROTOBUF_OPERATOR=to_json "$BENTO_IMAGE" -r '/connect/processors/*.yaml' test /connect/tests/... ||
      fail "tests without enrich_$name in $BENTO_IMAGE (CONNECT_PIPELINE=$form)"
    # Bento's test exits 0 on a usage error: require the suites to have run
    grep -q succeeded "$tmp/out" || fail "no test ran without enrich_$name in $BENTO_IMAGE (CONNECT_PIPELINE=$form)"
  done
  rm -rf "$dir"
done
