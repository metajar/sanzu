#!/bin/sh
# Sanzu ClickHouse migration runner (POSIX sh + clickhouse-client).
# Runs as the `clickhouse-migrate` service (Docker) or a Job (Kubernetes).
#
# Env: CLICKHOUSE_HOST (clickhouse-01), CLICKHOUSE_PORT (9000), CLICKHOUSE_USER (default),
#      CLICKHOUSE_PASSWORD (''), MIGRATIONS_DIR (/migrations), CLUSTER (sanzu),
#      WAIT_TIMEOUT seconds (180).
#
# Waits for Keeper and every replica of the cluster, creates database `sanzu` and the
# tracking table `sanzu.schema_migrations` ON CLUSTER, then applies NNNN_*.sql in numeric
# order, skipping files already recorded. Exits non-zero on the first failure.
set -eu

CLICKHOUSE_HOST="${CLICKHOUSE_HOST:-clickhouse-01}"
CLICKHOUSE_PORT="${CLICKHOUSE_PORT:-9000}"
CLICKHOUSE_USER="${CLICKHOUSE_USER:-default}"
CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-}"
MIGRATIONS_DIR="${MIGRATIONS_DIR:-/migrations}"
CLUSTER="${CLUSTER:-sanzu}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-180}"

log() { echo "migrate: $*"; }
die() { echo "migrate: ERROR: $*" >&2; exit 1; }

# ch HOST PORT [client args...]
ch() {
    _h="$1"; _p="$2"; shift 2
    if [ -n "$CLICKHOUSE_PASSWORD" ]; then
        clickhouse-client --host "$_h" --port "$_p" --user "$CLICKHOUSE_USER" \
            --password "$CLICKHOUSE_PASSWORD" "$@"
    else
        clickhouse-client --host "$_h" --port "$_p" --user "$CLICKHOUSE_USER" "$@"
    fi
}
q() { ch "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT" --query "$1"; }

# wait_for DESCRIPTION COMMAND...
wait_for() {
    _what="$1"; shift
    _start=$(date +%s)
    until "$@" >/dev/null 2>&1; do
        if [ $(( $(date +%s) - _start )) -ge "$WAIT_TIMEOUT" ]; then
            die "timed out after ${WAIT_TIMEOUT}s waiting for $_what"
        fi
        sleep 2
    done
}

wait_for "$CLICKHOUSE_HOST:$CLICKHOUSE_PORT" q "SELECT 1"
wait_for "Keeper" q "SELECT count() FROM system.zookeeper WHERE path = '/'"

replicas=$(q "SELECT DISTINCT host_name || ':' || toString(port) FROM system.clusters WHERE cluster = '$CLUSTER'")
[ -n "$replicas" ] || die "cluster '$CLUSTER' not found on $CLICKHOUSE_HOST"
# The migration files say ON CLUSTER '{cluster}': a macro that differs from CLUSTER would put the
# tables on another cluster than the one waited for here.
macro=$(q "SELECT substitution FROM system.macros WHERE macro = 'cluster'")
[ "$macro" = "$CLUSTER" ] || die "macro {cluster} is '$macro' on $CLICKHOUSE_HOST, want CLUSTER '$CLUSTER'"
for r in $replicas; do
    wait_for "replica $r" ch "${r%:*}" "${r##*:}" --query "SELECT 1"
done

q "CREATE DATABASE IF NOT EXISTS sanzu ON CLUSTER '$CLUSTER'" >/dev/null \
    || die "creating database sanzu"
q "CREATE TABLE IF NOT EXISTS sanzu.schema_migrations ON CLUSTER '$CLUSTER'
   (version String, applied_at DateTime)
   ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
   ORDER BY version" >/dev/null \
    || die "creating sanzu.schema_migrations"

applied=0
skipped=0
# Numeric order: the NNNN prefix is zero-padded, so a plain sort works.
for f in $(ls "$MIGRATIONS_DIR" | grep -E '^[0-9]{4}_.*\.sql$' | sort); do
    v="$f"
    n=$(q "SELECT count() FROM sanzu.schema_migrations WHERE version = '$v'")
    if [ "$n" != "0" ]; then
        skipped=$((skipped + 1))
        continue
    fi
    log "applying $v"
    if ! out=$(ch "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT" --multiquery < "$MIGRATIONS_DIR/$f" 2>&1); then
        echo "$out" >&2
        die "migration $v failed"
    fi
    q "INSERT INTO sanzu.schema_migrations (version, applied_at) VALUES ('$v', now())" \
        || die "recording $v"
    applied=$((applied + 1))
done

log "done: $applied applied, $skipped already applied"
