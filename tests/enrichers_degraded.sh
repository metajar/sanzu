#!/bin/sh
# A broken enricher never loses or dead-letters a flow (PRD N3, E6; design D9).
# No stack: the hot path of connect/pipeline.yaml (flow_${CONNECT_PIPELINE:native} in
# connect/processors/flow.yaml: decode, normalize, enrich) runs
# in the Sanzu Connect build on the fixture records, in both forms of the pipeline
# (CONNECT_PIPELINE=native and bloblang), and the output routes errored
# messages to a "dlq" file and everything else to a "stored" file, as the
# pipeline's output does. Cases, each with its own connect/enrichers/ directory:
#   unreachable source (per-key lookups, and a listed source), invalid token (the
#   service answers 403), malformed URL: every record stored and flagged
#   "<name>:unavailable", the enricher's columns present and empty, nothing in the
#   dlq, sanzu_enrich_errors_total{processor="<name>"} counted, token not logged;
#   a directory that cannot be loaded (malformed YAML, unknown enricher): every
#   record stored and flagged "enrichers:unavailable" by the guard in
#   connect/processors/enrich_plugins.yaml and counted; Bento refuses to start.
# Quiet on success; exits non-zero with a reason on failure.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
CONNECT_IMAGE=${CONNECT_IMAGE:-$("$root/tests/enrichers_images.sh" connect)}
BENTO_IMAGE=${BENTO_IMAGE:-$("$root/tests/enrichers_images.sh" bento)}
PYTHON_IMAGE=python:3.13.18-alpine3.24
ROWS=200
TOKEN=wrong-token-7f3a9c

tmp=$(mktemp -d)
chmod 755 "$tmp"
con=sanzu-enr-degraded-$$
srv=sanzu-enr-403-$$
trap 'docker rm -f "$con" "$srv" >/dev/null 2>&1; rm -rf "$tmp"' EXIT
trap 'exit 1' INT TERM
fail() { echo "enrichers_degraded: FAIL: $*" >&2; [ -s "$tmp/log" ] && tail -20 "$tmp/log" >&2; exit 1; }
cd "$root"

# input: the fixture records, then an input that never ends, so that Connect stays
# up for its metrics to be read.
set -- connect/tests/fixtures/*.bin
nfix=$#
b64=$(for f in "$@"; do printf '"%s",' "$(base64 -w0 "$f")"; done | sed 's/,$//')
{
  printf 'http: { address: 0.0.0.0:4195 }\n'
  printf 'input:\n  broker:\n    inputs:\n      - generate:\n          count: %s\n          interval: 1ms\n' "$ROWS"
  printf "          mapping: 'root = [%s].index(counter() %% %d).decode(\"base64\")'\n" "$b64" "$nfix"
  printf '      - http_server: {}\n'
  # the `pipeline:` section of pipeline.yaml, as it is
  awk '/^pipeline:/ { p = 1; print; next } /^[a-z]/ { p = 0 } p' connect/pipeline.yaml
  cat <<'YAML'
output:
  switch:
    cases:
      - check: errored()
        output:
          file: { path: /out/dlq.jsonl, codec: lines }
      - output:
          file: { path: /out/stored.jsonl, codec: lines }
metrics:
  prometheus: {}
logger: { level: INFO, format: logfmt }
YAML
} >"$tmp/run.yaml"
chmod 644 "$tmp/run.yaml"

# case_dir NAME: a copy of connect/ whose enrichers/ holds only stdin, as NAME.yaml
case_dir() {
  dir=$tmp/$1
  mkdir -p "$dir/out"
  chmod 755 "$dir"
  chmod 777 "$dir/out"
  cp -R "$root/connect" "$dir/connect"
  rm -f "$dir"/connect/enrichers/*.yaml
  mkdir -p "$dir/connect/enrichers"
  cat >"$dir/connect/enrichers/$1.yaml"
}

# run_case NAME FLAG PROCESSOR [docker run options]: in each form of the pipeline, all rows
# stored with FLAG, none dead-lettered, errors counted for PROCESSOR.
run_case() {
  for form in native bloblang; do
    rm -f "$tmp/$1"/out/*.jsonl
    run_form "$form" "$@"
  done
}

run_form() {
  form=$1 name="$2 ($1)" flag=$3 proc=$4 dir=$2
  shift 4
  # no ClickHouse here: the column check fails fast and enrichment goes on
  docker run -d --name "$con" -e CLICKHOUSE_URL=http://127.0.0.1:1 -e CONNECT_PIPELINE="$form" "$@" \
    -v "$tmp/$dir/connect:/connect:ro" -v "$tmp/$dir/out:/out" \
    -v "$tmp/run.yaml:/run.yaml:ro" "$CONNECT_IMAGE" run --chilled -r '/connect/processors/*.yaml' /run.yaml >"$tmp/log" 2>&1 ||
    fail "$name: Connect did not start"
  i=0
  while :; do
    done_rows=$(cat "$tmp/$dir"/out/*.jsonl 2>/dev/null | wc -l)
    [ "$done_rows" -ge "$ROWS" ] && break
    i=$((i + 1))
    [ "$i" -le 120 ] || { docker logs "$con" >"$tmp/log" 2>&1; fail "$name: only $done_rows of $ROWS rows after 60 s"; }
    sleep 0.5
  done
  docker exec "$con" wget -q -O - http://127.0.0.1:4195/metrics >"$tmp/metrics" || fail "$name: no /metrics"
  docker logs "$con" >"$tmp/log" 2>&1
  docker rm -f "$con" >/dev/null

  [ ! -s "$tmp/$dir/out/dlq.jsonl" ] || fail "$name: $(wc -l <"$tmp/$dir/out/dlq.jsonl") records went to the dlq"
  python3 - "$tmp/$dir/out/stored.jsonl" "$ROWS" "$flag" "$proc" <<'PY' || fail "$name: stored rows"
import json, sys
path, want, flag, proc = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
rows = [json.loads(l) for l in open(path)]
assert len(rows) == want, f"{len(rows)} rows stored, want {want}"
for r in rows:
    assert r["enrich_missing"].count(flag) == 1, f"flag {flag} not once in {r['enrich_missing']}"
    cols = {k: v for k, v in r.items() if k.startswith(proc + "_")}
    if proc == "enrichers":  # the guard writes no columns
        assert len(r) == 43, f"{len(r)} columns"
    else:
        assert len(r) == 44 and cols == {proc + "_team": ""}, f"{len(r)} columns, {cols}"
PY
  grep -E "^sanzu_enrich_errors_total\{[^}]*processor=\"$proc\"[^}]*\} [1-9]" "$tmp/metrics" >/dev/null ||
    { grep '^sanzu_enrich' "$tmp/metrics" >"$tmp/log"; fail "$name: no sanzu_enrich_errors_total for $proc"; }
  ! grep -q "$TOKEN" "$tmp/log" "$tmp/metrics" || fail "$name: the token is in the log or the metrics"
}

# remote NAME URL [extra YAML line]: a `remote` enricher keyed on the exporter
remote() {
  printf '%s:\n  type: remote\n  enabled: true\n  url: "%s"\n  keys: { device: exporter_address }\n  outputs: { team: string }\n' "$1" "$2"
  [ -z "${3:-}" ] || printf '  %s\n' "$3"
}
listed() { remote "$1" "$2" 'list: true'; printf '  preload_wait: 2s\n'; }

remote unreachable http://127.0.0.1:1 | case_dir unreachable
run_case unreachable unreachable:unavailable unreachable

listed unlisted http://127.0.0.1:1 | case_dir unlisted
run_case unlisted unlisted:unavailable unlisted

remote badurl '::not a url' | case_dir badurl
run_case badurl badurl:unavailable badurl

# A service that rejects every request with 403 and records what it was sent.
docker run -d --name "$srv" "$PYTHON_IMAGE" python -u -c '
import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(s):
        # one write per line: print() writes in pieces, which threads interleave
        sys.stdout.write("request %s %s auth %s\n" % (s.command, s.path, s.headers.get("Authorization")))
        s.send_response(403); s.send_header("Content-Length", "0"); s.end_headers()
    do_POST = do_GET
    def log_message(*a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", 8080), H).serve_forever()
' >"$tmp/log" 2>&1 || fail "starting the 403 service"
i=0
until docker exec "$srv" wget -q -O /dev/null http://127.0.0.1:8080/ 2>&1 | grep -q 403 ||
  docker logs "$srv" 2>&1 | grep -q '^request GET /'; do
  i=$((i + 1))
  [ "$i" -le 50 ] || fail "the 403 service did not come up"
  sleep 0.2
done

for mode in lookup list; do
  if [ "$mode" = lookup ]; then
    name=badtoken
    remote "$name" http://127.0.0.1:8080 | case_dir "$name"
  else
    name=badtokenlist
    listed "$name" http://127.0.0.1:8080 | case_dir "$name"
  fi
  env=SANZU_ENRICH_$(echo "$name" | tr a-z A-Z)_TOKEN
  run_case "$name" "$name:unavailable" "$name" --network "container:$srv" -e "$env=$TOKEN"
  docker logs "$srv" >"$tmp/log" 2>&1
  grep -q "/$mode auth Bearer $TOKEN" "$tmp/log" || fail "$name: the service did not get a /$mode request with the token"
done

# A directory that cannot be loaded: the guard.
printf 'broken:\n  enabled: [\n' | case_dir broken
run_case broken enrichers:unavailable enrichers
printf 'no_such_enricher:\n  enabled: true\n' | case_dir unknown
run_case unknown enrichers:unavailable enrichers
# Bento builds resources eagerly: it must refuse to start, not consume and error.
if docker run --rm -v "$tmp/broken/connect:/connect:ro" -v "$tmp/run.yaml:/run.yaml:ro" -e SANZU_PROTOBUF_OPERATOR=to_json \
  "$BENTO_IMAGE" --chilled -r '/connect/processors/*.yaml' -c /run.yaml >"$tmp/log" 2>&1; then
  fail "$BENTO_IMAGE started with a broken enricher directory"
fi
grep -q 'failed to initialise resources' "$tmp/log" || fail "$BENTO_IMAGE failed for another reason"
