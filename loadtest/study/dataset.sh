#!/bin/sh
# Load a flows_local dump (Native, zstd) into the running stack of this worktree and print row
# counts. Inserting into sanzu.flows_local fires the rollup materialized views, so flows_1m/5m/1h
# fill too. Also exports: `dataset.sh --export OUT.native.zst` dumps flows_local of clickhouse-01.
#   loadtest/study/dataset.sh [--help] FILE.native.zst
#   loadtest/study/dataset.sh --export FILE.native.zst
#   loadtest/study/dataset.sh --into sanzu_study.NAME FILE.native.zst   (scratch table, no rollups/MVs fire)
# Env: ENV_FILE (./.env, for the compose project), CH_SERVICE (clickhouse-01).
set -eu
case "${1:-}" in -h|--help|"") sed -n '2,9p' "$0"; exit 0;; esac
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
SVC="${CH_SERVICE:-clickhouse-01}"
dc() { docker compose --env-file "$ENV_FILE" -f deploy/docker/compose.yaml "$@"; }
q() { dc exec -T "$SVC" clickhouse-client -q "$1"; }
if [ "$1" = --export ]; then
  [ $# = 2 ] || { echo "usage: $0 --export OUT.native.zst" >&2; exit 2; }
  q "SELECT * FROM sanzu.flows_local FORMAT Native" | zstd -T0 -3 -q -f -o "$2"
  ls -l "$2"; exit 0
fi
if [ "$1" = --into ]; then
  [ $# = 3 ] || { echo "usage: $0 --into DB.TABLE FILE.native.zst" >&2; exit 2; }
  tbl=$2; file=$3
  [ -r "$file" ] || { echo "dataset.sh: cannot read $file" >&2; exit 2; }
  q "CREATE DATABASE IF NOT EXISTS ${tbl%%.*}"
  q "DROP TABLE IF EXISTS $tbl SYNC"
  q "CREATE TABLE $tbl AS sanzu.flows_local ENGINE = MergeTree PARTITION BY toYYYYMMDD(time_received) ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)"
  zstd -dc "$file" | dc exec -T "$SVC" clickhouse-client -q "INSERT INTO $tbl FORMAT Native"
  echo "$tbl rows: $(q "SELECT count() FROM $tbl")"
  exit 0
fi
[ -r "$1" ] || { echo "dataset.sh: cannot read $1" >&2; exit 2; }
before=$(q "SELECT count() FROM sanzu.flows_local")
zstd -dc "$1" | dc exec -T "$SVC" clickhouse-client --max_insert_block_size=50000 --min_insert_block_size_rows=50000 -q "INSERT INTO sanzu.flows_local FORMAT Native"
echo "flows_local rows: $before -> $(q 'SELECT count() FROM sanzu.flows_local')"
for t in flows_1m_local flows_5m_local flows_1h_local; do
  echo "$t rows: $(q "SELECT count() FROM sanzu.$t")"
done
