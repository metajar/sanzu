#!/bin/sh
# Cluster-free monitoring checks (make test-monitoring-rules):
#   1. promtool check config: prometheus/prometheus.yaml and every rule file it loads;
#   2. promtool test rules: prometheus/tests/*_test.yaml;
#   3. every alert and recording rule in prometheus/rules/ is named in some test;
#   4. offline check of grafana/dashboards/pipeline-health.json (tests/monitoring_dashboard.py).
# promtool runs in the pinned Prometheus image (docs/versions.md). Quiet on success.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
IMAGE=prom/prometheus:v3.16.0

fail() { echo "monitoring_rules: FAIL: $*" >&2; exit 1; }

promtool() {
    docker run --rm -v "$ROOT/prometheus:/etc/prometheus:ro" -w /etc/prometheus/tests \
        --entrypoint promtool "$IMAGE" "$@"
}

out=$(promtool check config /etc/prometheus/prometheus.yaml 2>&1) || { echo "$out" >&2; fail "promtool check config"; }
out=$(promtool test rules $(cd "$ROOT/prometheus/tests" && ls *_test.yaml) 2>&1) || { echo "$out" >&2; fail "promtool test rules"; }

names=$(sed -n 's/^[[:space:]]*-[[:space:]]*\(alert\|record\):[[:space:]]*\([^[:space:]]*\).*/\2/p' "$ROOT"/prometheus/rules/*.yaml)
[ -n "$names" ] || fail "no rules found in prometheus/rules/"
for n in $names; do
    grep -qE "(alertname: $n\$|expr: $n\$)" "$ROOT"/prometheus/tests/*_test.yaml || fail "rule $n has no test in prometheus/tests/"
done

python3 "$ROOT/tests/monitoring_dashboard.py"
