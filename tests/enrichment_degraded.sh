#!/bin/sh
# Degraded data sources (PRD N3, E6, N1): a missing or corrupt data file must not
# stop the pipeline. For each enrich_<name> processor and each data file it uses
# (every /connect/data/gen/... path in connect/processors/<name>.yaml), in a temp
# copy of connect/ with that file (a) deleted and (b) replaced by garbage:
#   - every connect/tests/fixtures/*.bin record goes through the whole pipeline in
#     Connect (the stack's runtime), in both forms (CONNECT_PIPELINE=native and bloblang), and
#     comes out NOT errored (so it is not routed to flows-dlq), with all 43 columns, the
#     processor's own columns empty and "<name>" in enrich_missing;
#   - a short live run in Connect (`run --chilled`, as deploy/docker/connect.yaml
#     starts it) counts sanzu_enrich_errors_total for that processor.
#   - Bento (compatibility runtime) refuses to start (non-zero exit), because it
#     builds resources eagerly.
# Also checks that the stack starts Connect with --chilled: without it a missing or
# corrupt .blobl is a startup lint error and Connect stores nothing.
# Quiet on success; exits non-zero with a reason on failure.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
# Connect and Bento here are the Sanzu builds of this checkout (enrichers/build/):
# connect/processors/enrich_plugins.yaml needs them.
CONNECT_IMAGE=${CONNECT_IMAGE:-$("$root/tests/enrichers_images.sh" connect)}
BENTO_IMAGE=${BENTO_IMAGE:-$("$root/tests/enrichers_images.sh" bento)}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "enrichment_degraded: FAIL: $*" >&2; [ -s "$tmp/out" ] && tail -20 "$tmp/out" >&2; exit 1; }
run() { docker run --rm -v "$dir:/connect:ro" "$@" >"$tmp/out" 2>&1; }

empty_cols() {
  case $1 in
    exporter)  echo 'this.exporter_name == "" && this.exporter_site == "" && this.exporter_role == ""' ;;
    interface) echo 'this.in_if_name == "" && this.out_if_name == "" && this.in_if_speed == 0 && this.out_if_speed == 0' ;;
    geoip)     echo 'this.src_country == "" && this.dst_country == ""' ;;
    prefix)    echo 'this.src_net_name == "" && this.dst_net_name == ""' ;;
    *)         echo 'true' ;;
  esac
}

# A normalized row, as the pipeline's normalize step emits it, for the live run.
row='{"time_received":1733312000,"time_flow_start":0,"time_flow_end":0,"sampling_rate":1,"flow_type":"IPFIX","exporter_address":"::ffff:192.168.1.1","exporter_name":"","exporter_site":"","exporter_role":"","in_if_index":3,"out_if_index":7,"in_if_name":"","in_if_description":"","in_if_boundary":"","out_if_name":"","out_if_description":"","out_if_boundary":"","in_if_speed":0,"out_if_speed":0,"src_addr":"::ffff:10.0.0.1","dst_addr":"::ffff:203.0.113.9","src_port":443,"dst_port":51234,"src_as":0,"dst_as":0,"src_country":"","dst_country":"","src_net_name":"","src_net_site":"","src_net_role":"","src_net_tenant":"","dst_net_name":"","dst_net_site":"","dst_net_role":"","dst_net_tenant":"","ip_version":4,"proto":6,"tcp_flags":0,"ip_tos":0,"forwarding_status":0,"bytes":100,"packets":1,"enrich_missing":[]}'

write_tests() { # $1 dir  $2 label  $3 bloblang check
  {
    echo "tests:"
    for b in "$1"/tests/fixtures/*.bin; do
      printf '  - name: "%s: %s"\n' "$2" "$(basename "$b")"
      printf "    target_processors: '../pipeline.yaml#/pipeline/processors'\n"
      printf '    input_batch:\n      - file_content: ./fixtures/%s\n' "$(basename "$b")"
      printf "    output_batches:\n      - - bloblang: '%s'\n" "$3"
    done
  } >"$1/tests/degraded_test.yaml"
}

write_run() { # $1 dir  $2 processor name
  {
    printf 'input:\n  generate:\n    count: 3\n    interval: ""\n'
    printf "    mapping: 'root = %s'\n" "$row"
    printf 'pipeline:\n  threads: 1\n  processors:\n    - resource: enrich_%s\n' "$2"
    printf 'output: { drop: {} }\n'
    printf 'metrics:\n  logger: { push_interval: 1h, flush_metrics: true }\n'
    printf 'logger: { level: INFO, format: logfmt }\n'
  } >"$1/tests/degraded_run.yaml"
}

cd "$root"
grep -Eq '^[[:space:]]*command:.*"run",[[:space:]]*"--chilled"' deploy/docker/connect.yaml ||
  fail "deploy/docker/connect.yaml must start Connect with run --chilled"
# flow.yaml's sanzu_flow (the native form) reads the same files as the four enrich_* resources
for path in $(cat connect/processors/exporter.yaml connect/processors/interface.yaml connect/processors/geoip.yaml \
    connect/processors/prefix.yaml | grep -o '/connect/data/gen/[A-Za-z0-9_.-]*' | sort -u); do
  grep -q "$path" connect/processors/flow.yaml || fail "connect/processors/flow.yaml (sanzu_flow) does not read $path"
done
checked=0
for pf in connect/processors/*.yaml; do
  name=$(basename "$pf" .yaml)
  # no data files of its own: tests/enrichers_degraded.sh breaks its sources
  [ "$name" = enrich_plugins ] && continue
  # both forms of the pipeline (checked below through the pipeline), not an enrich_* resource
  [ "$name" = flow ] && continue
  files=$(grep -o '/connect/data/gen/[A-Za-z0-9_.-]*' "$pf" | sort -u)
  [ -n "$files" ] || fail "$pf references no /connect/data/gen/ file"
  for path in $files; do
    for mode in missing corrupt; do
      dir=$tmp/$name-$mode
      rm -rf "$dir"; cp -R "$root/connect" "$dir"
      target=$dir/${path#/connect/}
      [ -f "$target" ] || fail "$pf uses $path, which does not exist in the repo"
      if [ "$mode" = missing ]; then rm -f "$target"; else printf 'not a data file\n' >"$target"; fi
      rm -f "$dir"/tests/*_test.yaml

      write_tests "$dir" "$mode $path" \
        "!errored() && this.keys().length() == 43 && this.enrich_missing.contains(\"$name\") && $(empty_cols "$name")"
      for form in native bloblang; do
        run -e CONNECT_PIPELINE=$form "$CONNECT_IMAGE" test -r '/connect/processors/*.yaml' /connect/tests/degraded_test.yaml ||
          fail "$mode $path: flows errored or not flagged in $CONNECT_IMAGE (CONNECT_PIPELINE=$form)"
      done
      # Bento builds resources eagerly: a broken data file must stop it at startup
      # (non-zero exit, nothing consumed), never let it run and error every flow.
      write_run "$dir" "$name"
      if run "$BENTO_IMAGE" --chilled -r '/connect/processors/*.yaml' -c /connect/tests/degraded_run.yaml; then
        fail "$mode $path: $BENTO_IMAGE started although the data file is broken"
      fi
      grep -q 'failed to initialise resources' "$tmp/out" ||
        fail "$mode $path: $BENTO_IMAGE failed for another reason"

      run "$CONNECT_IMAGE" run --chilled -r '/connect/processors/*.yaml' /connect/tests/degraded_run.yaml ||
        fail "$mode $path: live run exited non-zero"
      # the run uses only enrich_$name (3 flows); the logger exporter prints no labels
      grep -q 'name=sanzu_enrich_errors_total value=3' "$tmp/out" ||
        fail "$mode $path: no sanzu_enrich_errors_total for $name in the live run's metrics"
      checked=$((checked + 1))
      rm -rf "$dir"
    done
  done
done
[ "$checked" -ge 8 ] || fail "only $checked cases checked"
