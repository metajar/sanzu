#!/usr/bin/env bash
# Live test of clickhouse/migrate.sh on 2 shards x 2 replicas (B3): `make test-migrate-2shard`.
#
# Needs Docker. NOT run by `make test`. Stack: one Keeper and clickhouse-01..04 from
# deploy/docker/clickhouse.yaml + compose.2shard.yaml, without Kafka, Connect or Grafana, in its own
# Compose project (default sanzu-migrate-2shard) on its own host ports. It refuses to start if that
# project has any container, network or volume, and it removes only that project.
#
# The Service name is made deterministic: the migrator is started by hand with CLICKHOUSE_HOST
# clickhouse-01 (shard 1), then clickhouse-03 (shard 2). `up` never starts clickhouse-migrate.
#
#   tests/migrate_2shard.sh [--runner old|new|both] [--keep] [--dry-run] [--project NAME]
#
#   old   the runner of v0.1.1 (git show v0.1.1:clickhouse/migrate.sh) must SHOW the defect:
#         files recorded on shard 1 only; then, with shard 2 holding every record except 0203, a run
#         through clickhouse-03 sets four windows back to 100000.
#   new   the runner of this tree, from an empty stack.
#   both  (default) old, then the new runner on the very same state.
# Then (new and both): one server stopped; a shard rebuilt empty, without and with its tables; a
# migration that fails on one shard half way; the upgrade from the four files of 0.1.1.
#
# --dry-run prints every command it would run, runs none, and prints what it needs.
set -u
cd "$(dirname "$0")/.."
ROOT=$PWD

RUNNER=both KEEP=0 DRY=0 PROJECT=${M2S_PROJECT:-sanzu-migrate-2shard}
HTTP_PORT=${M2S_HTTP_PORT:-28123} NATIVE_PORT=${M2S_NATIVE_PORT:-29000}
WT=${M2S_WAIT_TIMEOUT:-240}      # WAIT_TIMEOUT of the migrator
while [ $# -gt 0 ]; do
    case $1 in
        --runner) RUNNER=$2; shift ;;
        --keep) KEEP=1 ;;
        --dry-run) DRY=1 ;;
        --project) PROJECT=$2; shift ;;
        -h|--help) sed -n '2,24p' "$0"; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
    shift
done
case $RUNNER in old|new|both) ;; *) echo "--runner old|new|both" >&2; exit 2 ;; esac

IMAGE=$(sed -n 's/^ *image: *\(clickhouse\/clickhouse-server:[^ ]*\).*/\1/p' deploy/docker/clickhouse.yaml | head -1)
NET=${PROJECT}_default
TMP=$(mktemp -d)
FILES_DIR=$ROOT/clickhouse/migrations
OLD_SH=$TMP/migrate-0.1.1.sh
V011_DIR=$TMP/v0.1.1-migrations
SIX="flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local"
FOUR="flows_local flows_1m_local flows_5m_local flows_1h_local"
SERVERS="clickhouse-01 clickhouse-02 clickhouse-03 clickhouse-04"
PASS=0 FAILN=0

say() { printf '\n== %s\n' "$*"; }
ok() { PASS=$((PASS + 1)); echo "  ok:   $*"; }
bad() { FAILN=$((FAILN + 1)); echo "  FAIL: $*"; }
die() { echo "migrate_2shard: $*" >&2; exit 1; }

# x CMD...: run a side-effecting command (printed only with --dry-run).
x() {
    if [ $DRY = 1 ]; then printf '+'; printf ' %q' "$@"; echo; return 0; fi
    "$@"
}
# check DESCRIPTION: pass the result of a test as $?: check "text" [ a = b ]
check() {
    _d=$1; shift
    if [ $DRY = 1 ]; then echo "  check: $_d"; return 0; fi
    if "$@"; then ok "$_d"; else bad "$_d"; fi
}

dc() {
    if [ $DRY = 1 ]; then echo "+ docker compose -p $PROJECT --project-directory deploy/docker -f deploy/docker/clickhouse.yaml -f deploy/docker/compose.2shard.yaml -f <override.yaml> $*"; return 0; fi
    docker compose -p "$PROJECT" --project-directory deploy/docker \
        -f deploy/docker/clickhouse.yaml -f deploy/docker/compose.2shard.yaml -f "$TMP/override.yaml" "$@"
}
# chx SERVER SQL...: one query on one server, raw output
chx() {
    _s=$1; shift
    if [ $DRY = 1 ]; then echo "+ docker compose -p $PROJECT ... exec -T $_s clickhouse-client --format TSVRaw --query '$*'" >&2; return 0; fi
    dc exec -T "$_s" clickhouse-client --format TSVRaw --query "$*" </dev/null
}

# migrate RUNNER HOST [MIGRATIONS_DIR] [WAIT_TIMEOUT]: the migrator in a container of its own on the
# project network; output in $TMP/migrate.out, status in $RC. The Service is HOST: clickhouse-01 is
# shard 1, clickhouse-03 is shard 2.
migrate() {
    _r=$1 _h=$2 _d=${3:-$FILES_DIR} _w=${4:-$WT}
    _sh=$ROOT/clickhouse/migrate.sh
    [ "$_r" = old ] && _sh=$OLD_SH
    echo "  migrate: runner=$_r CLICKHOUSE_HOST=$_h dir=$(basename "$_d")"
    if [ $DRY = 1 ]; then
        echo "+ docker run --rm --network $NET -e CLICKHOUSE_HOST=$_h -e CLICKHOUSE_PORT=9000 -e CLICKHOUSE_USER=default -e CLICKHOUSE_PASSWORD= -e MIGRATIONS_DIR=/migrations -e WAIT_TIMEOUT=$_w -v $_sh:/migrate.sh:ro -v $_d:/migrations:ro --entrypoint /bin/sh $IMAGE /migrate.sh"
        RC=0; : > "$TMP/migrate.out"; return 0
    fi
    docker run --rm --network "$NET" -e CLICKHOUSE_HOST="$_h" -e CLICKHOUSE_PORT=9000 -e CLICKHOUSE_USER=default \
        -e CLICKHOUSE_PASSWORD= -e MIGRATIONS_DIR=/migrations -e WAIT_TIMEOUT="$_w" \
        -v "$_sh:/migrate.sh:ro" -v "$_d:/migrations:ro" --entrypoint /bin/sh "$IMAGE" /migrate.sh > "$TMP/migrate.out" 2>&1
    RC=$?
    sed 's/^/    | /' "$TMP/migrate.out" | tail -n 40
    echo "  migrate: exit $RC"
}

sync_sm() { chx "$1" "SYSTEM SYNC REPLICA sanzu.schema_migrations" >/dev/null 2>&1; }
versions() { # SERVER: applied versions (not started:), comma separated
    sync_sm "$1"
    chx "$1" "SELECT arrayStringConcat(groupArray(version), ',') FROM (SELECT version FROM sanzu.schema_migrations WHERE version NOT LIKE 'started:%' ORDER BY version)"
}
count_started() { sync_sm "$1"; chx "$1" "SELECT count() FROM sanzu.schema_migrations WHERE version LIKE 'started:%'"; }
window() { # SERVER TABLE
    chx "$1" "SELECT extract(engine_full, 'replicated_deduplication_window = ([0-9]+)') FROM system.tables WHERE database = 'sanzu' AND name = '$2'"
}
all_files() { ls "$FILES_DIR" | grep -E '^[0-9]{4}_.*\.sql$' | sort | paste -sd, -; }

records_equal_everywhere() { # DESCRIPTION EXPECTED
    _want=$2
    for s in $SERVERS; do
        _got=$(versions "$s")
        check "$1: $s holds exactly the expected records" [ "$_got" = "$_want" ]
    done
}
no_warning() { check "$1: the run printed no WARNING (a clean install must be quiet)" test "$(grep -c 'migrate: WARNING' "$TMP/migrate.out")" = 0; }
ran_files() { grep -c '^migrate: applying ' "$TMP/migrate.out"; }

wait_healthy() { x dc up -d --wait "$@"; }

# ---------------------------------------------------------------------------------------------
needs() {
    cat <<EOF

What this test needs (estimates, not measured):
  Containers: 1 Keeper (mem_limit 512m) + 4 ClickHouse servers (mem_limit 2g each) = at most 8.5 GiB;
              expect 2-3 GiB resident on an idle stack. One short-lived migrator container at a time.
  Disk:       the image $IMAGE (already local if the Docker stack ran here) and under 2 GiB of volumes
              (empty tables; removed with the project).
  Ports:      127.0.0.1:$HTTP_PORT (HTTP) and 127.0.0.1:$NATIVE_PORT (native) of clickhouse-01 only.
  Project:    $PROJECT (network $NET, volumes ${PROJECT}_*). Nothing else on this host is touched.
  Time:       about 20-30 minutes in all: stack up 1-2 min (twice), each full migrator run over four
              servers 1-3 min (every file, ON CLUSTER), five of them, the rest short.
  CPU:        mostly idle; the migrations create their tables and run a few ALTERs.
EOF
}

# ---------------------------------------------------------------------------------------------
cleanup() {
    rc=$?
    if [ $DRY = 0 ] && [ "${STARTED:-0}" = 1 ]; then
        if [ $KEEP = 1 ]; then
            echo "kept project $PROJECT (remove with: docker compose -p $PROJECT down -v --remove-orphans)"
        else
            dc down -v --remove-orphans >/dev/null 2>&1
        fi
    fi
    rm -rf "$TMP"
    exit $rc
}
trap cleanup EXIT

[ $DRY = 1 ] || command -v docker >/dev/null || die "docker not found"
git rev-parse -q --verify v0.1.1 >/dev/null || die "tag v0.1.1 not found (needed for the old runner and the upgrade)"
git show v0.1.1:clickhouse/migrate.sh > "$OLD_SH" || die "cannot read v0.1.1:clickhouse/migrate.sh"
mkdir -p "$V011_DIR"
git archive v0.1.1 clickhouse/migrations | tar -x -C "$TMP" || die "cannot extract the v0.1.1 migrations"
mv "$TMP/clickhouse/migrations/"* "$V011_DIR"/
V011_N=$(ls "$V011_DIR" | grep -c '\.sql$')
echo "v0.1.1 has $V011_N migration files: $(ls "$V011_DIR" | paste -sd' ' -)"
[ "$V011_N" = 4 ] || die "expected the four files of 0.1.1, found $V011_N"

# connect has no image in compose.2shard.yaml (connect.yaml provides it): a stub that never starts.
cat > "$TMP/override.yaml" <<EOF
services:
  connect:
    image: $IMAGE
    profiles: ["never"]
EOF
export CLICKHOUSE_HTTP_PORT=$HTTP_PORT CLICKHOUSE_NATIVE_PORT=$NATIVE_PORT BIND_ADDR=127.0.0.1

if [ $DRY = 0 ]; then
    [ -z "$(docker ps -aq --filter "label=com.docker.compose.project=$PROJECT")" ] \
        || die "project $PROJECT has containers: refusing to start (remove it yourself, or use --project)"
    [ -z "$(docker network ls -q --filter "label=com.docker.compose.project=$PROJECT")" ] \
        || die "project $PROJECT has a network: refusing to start"
    [ -z "$(docker volume ls -q --filter "label=com.docker.compose.project=$PROJECT")" ] \
        || die "project $PROJECT has volumes: refusing to start"
fi
needs

up_fresh() {
    STARTED=1
    wait_healthy clickhouse-keeper clickhouse-01 clickhouse-02 clickhouse-03 clickhouse-04
}
wipe() { # the cluster, volumes included: our project only
    x dc down -v --remove-orphans
    up_fresh
}

ALL=$(all_files)
# ---------------------------------------------------------------------------------------------
if [ $RUNNER = old ] || [ $RUNNER = both ]; then
    say "1. old runner (v0.1.1): the defect"
    up_fresh
    migrate old clickhouse-01
    check "old runner: first install through clickhouse-01 exits 0" [ "$RC" = 0 ]
    for s in clickhouse-01 clickhouse-02; do
        check "old runner: $s (shard 1) holds every record" [ "$(versions "$s")" = "$ALL" ]
    done
    for s in clickhouse-03 clickhouse-04; do
        check "old runner: DEFECT SHOWN: $s (shard 2) holds no record" [ "$(versions "$s")" = "" ]
    done
    say "1b. shard 2 holds every record except 0203; the old runner through clickhouse-03"
    x chx clickhouse-03 "INSERT INTO sanzu.schema_migrations (version, applied_at) SELECT version, applied_at FROM remote('clickhouse-01:9000', 'sanzu', 'schema_migrations') WHERE version != '0203_exactly_once.sql'"
    migrate old clickhouse-03
    check "old runner: it ran 0203 again" grep -q 'applying 0203_exactly_once.sql' "$TMP/migrate.out"
    for t in $FOUR; do
        check "old runner: DEFECT SHOWN: $t is back at window 100000" [ "$(window clickhouse-01 $t)" = 100000 ]
    done
    for t in flows_distinct_5m_local flows_distinct_1h_local; do
        check "old runner: $t stays at 250000" [ "$(window clickhouse-01 $t)" = 250000 ]
    done
    # The same state for the new runner: 0203 not recorded on shard 2 again. The windows stay damaged.
    x chx clickhouse-03 "ALTER TABLE sanzu.schema_migrations DELETE WHERE version = '0203_exactly_once.sql' SETTINGS mutations_sync = 2"
fi

if [ $RUNNER = old ]; then
    :
elif [ $RUNNER = new ]; then
    say "2. new runner from an empty stack"
    up_fresh
    migrate new clickhouse-01
    check "new runner: first install exits 0" [ "$RC" = 0 ]
    check "new runner: first install applied every file" [ "$(ran_files)" = "$(echo "$ALL" | tr ',' '\n' | wc -l)" ]
    records_equal_everywhere "new runner, first install" "$ALL"
    no_warning "new runner, first install"
    check "new runner: first install ends with the schema check" grep -q 'schema: every server matches' "$TMP/migrate.out"
else
    say "2. new runner on the state above"
    migrate new clickhouse-03
    check "new runner: no file runs" [ "$(ran_files)" = 0 ]
    records_equal_everywhere "new runner on the old state" "$ALL"
    if [ $RUNNER = both ]; then
        check "new runner: the damage of the old runner is found (exit 4)" [ "$RC" = 4 ]
        for t in $FOUR; do
            check "new runner: names $t" grep -q "sanzu.$t" "$TMP/migrate.out"
        done
        # What 0216 sets, per its ALTER, then the run is clean.
        for t in $FOUR; do
            x dc exec -T clickhouse-01 clickhouse-client --query "ALTER TABLE sanzu.$t ON CLUSTER 'sanzu' MODIFY SETTING replicated_deduplication_window = 250000, replicated_deduplication_window_seconds = 3600"
        done
        migrate new clickhouse-01
        check "new runner: exit 0 after the ALTERs" [ "$RC" = 0 ]
        no_warning "new runner, after the ALTERs"
    fi
fi

# ---------------------------------------------------------------------------------------------
if [ $RUNNER = new ] || [ $RUNNER = both ]; then
    say "3. a clean second run, through the other shard"
    migrate new clickhouse-03
    check "a second run exits 0 and runs nothing" [ "$RC" = 0 ] && check "no file ran" [ "$(ran_files)" = 0 ]
    no_warning "second run"

    say "4. one server stopped"
    x dc stop clickhouse-04
    migrate new clickhouse-03 "$FILES_DIR" 20
    check "a stopped server: exit non-zero" [ "$RC" != 0 ]
    check "a stopped server: it is named" grep -q 'clickhouse-04' "$TMP/migrate.out"
    check "a stopped server: nothing applied" [ "$(ran_files)" = 0 ]
    x dc start clickhouse-04
    wait_healthy clickhouse-04
    migrate new clickhouse-01
    check "after the restart: exit 0" [ "$RC" = 0 ]

    say "5. shard 2 rebuilt empty, without its tables, then with them"
    # The two servers of shard 2 are removed with their volumes. Keeper still holds their replicas:
    # drop them first (runbook step 6), table by table, from the path and name each one had.
    REPL=$TMP/replicas.tsv
    if [ $DRY = 1 ]; then
        echo "+ (on clickhouse-03 and -04) SELECT zookeeper_path, replica_name FROM system.replicas WHERE database = 'sanzu'"
        echo "+ (on clickhouse-01) SHOW CREATE TABLE sanzu.<each table but schema_migrations>, locals first, then Distributed, then views"
    else
        for s in clickhouse-03 clickhouse-04; do
            chx $s "SELECT zookeeper_path, replica_name FROM system.replicas WHERE database = 'sanzu'" >> "$REPL"
        done
        TABLES_DDL=$TMP/ddl.sql
        : > "$TABLES_DDL"
        for n in $(chx clickhouse-01 "SELECT name FROM system.tables WHERE database = 'sanzu' AND name != 'schema_migrations' ORDER BY if(engine LIKE 'Replicated%', 0, if(engine = 'Distributed', 1, 2)), name"); do
            echo "$(chx clickhouse-01 "SHOW CREATE TABLE sanzu.$n" | paste -sd' ' -);" >> "$TABLES_DDL"
        done
        # A SHOW CREATE that printed an expanded path would make the rebuilt servers join shard 1's replica set.
        if grep -q "ReplicatedMergeTree('/clickhouse/tables/0*1/" "$TABLES_DDL"; then
            die "SHOW CREATE TABLE prints expanded macros here (shard 01 in a path): cannot copy the tables safely; stage 5 stopped"
        fi
    fi
    x dc stop clickhouse-03 clickhouse-04
    x dc rm -f -s -v clickhouse-03 clickhouse-04
    for v in clickhouse-03-data clickhouse-03-cold clickhouse-04-data clickhouse-04-cold; do x docker volume rm "${PROJECT}_$v"; done
    if [ $DRY = 1 ]; then
        echo "+ (on clickhouse-01, for each replica read above) SYSTEM DROP REPLICA '<replica_name>' FROM ZKPATH '<zookeeper_path>'"
    else
        while IFS="$(printf '\t')" read -r zk rn; do
            [ -n "$zk" ] && chx clickhouse-01 "SYSTEM DROP REPLICA '$rn' FROM ZKPATH '$zk'"
        done < "$REPL"
    fi
    wait_healthy clickhouse-03 clickhouse-04
    BEFORE=$(versions clickhouse-01)
    # A server with an empty disk may replay the ON CLUSTER tasks still in Keeper's DDL queue and so get
    # its tables by itself. Not knowable here: if it did, the "without tables" case cannot be shown.
    if [ $DRY = 0 ] && [ "$(chx clickhouse-03 "SELECT count() FROM system.tables WHERE database = 'sanzu'" 2>/dev/null)" != 0 ]; then
        echo "  INFO: the rebuilt servers replayed the DDL queue and already have tables; 'without tables' is not shown"
    else
        migrate new clickhouse-01
        check "shard 2 without tables: exit 3" [ "$RC" = 3 ]
        check "shard 2 without tables: names clickhouse-03" grep -q 'clickhouse-03' "$TMP/migrate.out"
        check "shard 2 without tables: nothing ran" [ "$(ran_files)" = 0 ]
        check "shard 2 without tables: no started: row on shard 2" [ "$(count_started clickhouse-03)" = 0 ]
        check "shard 2 without tables: no record on shard 2" [ "$(versions clickhouse-03)" = "" ]
        check "shard 2 without tables: shard 1 unchanged" [ "$(versions clickhouse-01)" = "$BEFORE" ]
    fi
    # The tables, from a server that has them, on both rebuilt servers (no ON CLUSTER).
    for s in clickhouse-03 clickhouse-04; do
        if [ $DRY = 1 ]; then echo "+ (each saved SHOW CREATE statement) | docker compose -p $PROJECT ... exec -T $s clickhouse-client --multiquery"; continue; fi
        while IFS= read -r stmt; do
            [ -n "$stmt" ] && echo "$stmt" | dc exec -T "$s" clickhouse-client --multiquery 2>&1 | grep -v 'already exists' 
        done < "$TABLES_DDL"
    done
    migrate new clickhouse-03
    check "shard 2 with tables: exit 0" [ "$RC" = 0 ]
    check "shard 2 with tables: no file ran" [ "$(ran_files)" = 0 ]
    records_equal_everywhere "shard 2 rebuilt" "$ALL"
    no_warning "shard 2 rebuilt"

    say "6. a migration that fails on one shard half way"
    HALF=$TMP/half-migrations
    x mkdir -p "$HALF"
    x cp "$FILES_DIR"/*.sql "$HALF"/
    if [ $DRY = 0 ]; then
        cat > "$HALF/0999_live_half.sql" <<'EOF'
-- live test: the table exists on the servers of shard 1 only, so this succeeds there and fails on shard 2.
ALTER TABLE sanzu.live_half ON CLUSTER '{cluster}' ADD COLUMN IF NOT EXISTS b UInt8;
EOF
    fi
    for s in clickhouse-01 clickhouse-02; do x chx $s "CREATE TABLE sanzu.live_half (a UInt8) ENGINE = MergeTree ORDER BY a"; done
    migrate new clickhouse-03 "$HALF"
    check "half way: exit non-zero" [ "$RC" != 0 ]
    for s in $SERVERS; do
        check "half way: $s holds started:0999_live_half.sql and no applied record" \
            [ "$(sync_sm "$s"; chx "$s" "SELECT countIf(version = 'started:0999_live_half.sql') || ',' || countIf(version = '0999_live_half.sql') FROM sanzu.schema_migrations")" = "1,0" ]
    done
    for s in clickhouse-03 clickhouse-04; do x chx $s "CREATE TABLE sanzu.live_half (a UInt8) ENGINE = MergeTree ORDER BY a"; done
    migrate new clickhouse-01 "$HALF"
    check "half way: the next run exits 0" [ "$RC" = 0 ]
    check "half way: it reports the unfinished file with its time" grep -q 'WARNING: 0999_live_half.sql was started at 20' "$TMP/migrate.out"
    check "half way: only that file ran" [ "$(ran_files)" = 1 ]
    records_equal_everywhere "half way, repaired" "$ALL,0999_live_half.sql"

    say "7. the upgrade from the four files of 0.1.1"
    wipe
    migrate old clickhouse-01 "$V011_DIR"
    check "0.1.1: install with its own runner and four files exits 0" [ "$RC" = 0 ]
    check "0.1.1: four records on shard 1, none on shard 2" [ "$(versions clickhouse-01)" = "$(ls "$V011_DIR" | paste -sd, -)" ] && check "0.1.1: shard 2 empty" [ "$(versions clickhouse-03)" = "" ]
    migrate new clickhouse-03
    check "upgrade: exit 0" [ "$RC" = 0 ]
    check "upgrade: the four old files do not run again" test "$(grep -c 'applying 0001_flows.sql\|applying 0100_\|applying 0101_\|applying 0102_' "$TMP/migrate.out")" = 0
    check "upgrade: every other file ran once" [ "$(ran_files)" = "$(( $(echo "$ALL" | tr ',' '\n' | wc -l) - V011_N ))" ]
    records_equal_everywhere "upgrade from 0.1.1" "$ALL"
    for t in $SIX; do
        check "upgrade: $t ends at 250000" [ "$(window clickhouse-03 $t)" = 250000 ]
    done
    migrate new clickhouse-01
    check "upgrade: a second run exits 0, runs nothing" [ "$RC" = 0 ] && check "nothing ran" [ "$(ran_files)" = 0 ]
fi

say "result: $PASS checks passed, $FAILN failed"
[ $DRY = 1 ] && echo "(dry run: nothing was executed, no check was evaluated)"
[ $FAILN = 0 ]
