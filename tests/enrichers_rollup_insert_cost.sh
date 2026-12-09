#!/bin/sh
# CPU cost of one 50,000-row INSERT into sanzu.flows_local on the running stack (every rollup MV fires
# on it): REPS inserts of 50,000 existing rows moved 5 years back (time_received - 5 years: the rows
# and their rollup rows are older than every TTL, never in the dashboards or the reconcile windows),
# each with its load average. Prints user+system CPU of the INSERT (ProfileEvents of its query_log
# row, MV work included) and its duration. Run it before and after the migration and compare.
# Usage: tests/enrichers_rollup_insert_cost.sh LABEL [REPS=5]    (ENV_FILE=.env)
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
ENV_FILE=${ENV_FILE:-$ROOT/.env}
PORT=$(sed -n 's/^CLICKHOUSE_HTTP_PORT=//p' "$ENV_FILE" | tail -n 1)
label=${1:?label}
reps=${2:-5}
q() { curl -sS --fail-with-body --data-binary "$1" "http://localhost:${PORT:-8123}/${2:-}"; }
for i in $(seq "$reps"); do
  id="u3-$label-$$-$i"
  load=$(cut -d' ' -f1-3 /proc/loadavg)
  q "INSERT INTO sanzu.flows_local SELECT * REPLACE (time_received - toIntervalYear(5) AS time_received)
     FROM (SELECT * FROM sanzu.flows_local WHERE time_received > now() - 600 ORDER BY cityHash64(time_received, src_port, dst_port, bytes) LIMIT 50000)" \
    "?query_id=$id&insert_deduplicate=0" >/dev/null
  q "SYSTEM FLUSH LOGS" >/dev/null
  q "SELECT '$label', $i, '$load', written_rows, round((ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6, 3) AS cpu_s, query_duration_ms
     FROM system.query_log WHERE query_id = '$id' AND type = 'QueryFinish' FORMAT TSV"
done
