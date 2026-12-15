#!/bin/sh
# clickhouse/raise_generation.sh and migration 0217. Quiet on success; non-zero with a reason on failure.
#   static  (make test) no stack: docker and kubectl are doubles that answer from a scenario. Checks every exit
#           status, that nothing is inserted on a refusal, and that the Helm password is on no command line.
#   live    (make test-sink-generation) the running Docker stack, one or two shards: the table is one
#           replicated table over all replicas of all shards; the script refuses while Connect runs, while an
#           INSERT by sanzu_ingest runs on another replica, and while a replica is down; a raise shows on every
#           replica, also to sanzu_ingest; a replica that does not fetch gives status 6; the table is synced to
#           disk on every replica; --check shows every replica, also while Connect runs, and finds a replica
#           that is down or behind and a raise that only raw still knows. Connect is
#           stopped and started again; the generations raised stay (usable at once at the end).
# Env overrides: ENV_FILE (./.env), COMPOSE_FILES (extra -f files, e.g. deploy/docker/compose.2shard.yaml).
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
RAISE="$ROOT/clickhouse/raise_generation.sh"
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' INT TERM
FSYNC="fsync_after_insert fsync_part_directory min_compressed_bytes_to_fsync_after_fetch min_compressed_bytes_to_fsync_after_merge"
fail() { echo "sink_generation: FAIL: $*" >&2; exit 1; }

# run WANT_STATUS WHAT [args...]: runs the script; stdout in $out, stderr in $tmp/err
run() {
    _want=$1; _what=$2; shift 2
    _rc=0
    out=$("$RAISE" "$@" 2>"$tmp/err") || _rc=$?
    [ "$_rc" = "$_want" ] || fail "$_what: exit status $_rc, want $_want: $(cat "$tmp/err")"
    [ "$_want" = 0 ] || [ -z "$out" ] || fail "$_what: a failed run printed '$out' on stdout"
}

static() {
    mkdir "$tmp/bin"
    # The double of both tools. Its answers come from the environment: CONNECT (what runs), REPLICAS
    # (spec.replicas), PODS, STATE (replicas, paths, read-only), RUNNING (INSERTs), SHOWN (replicas that show
    # the new generation), DOWN (the SQL that fails). It logs arguments, and the SQL it gets.
    cat >"$tmp/bin/docker" <<'SH2'
#!/bin/sh
echo "$(basename "$0") $*" >>"$LOG"
case "$*" in
  *exec*)
    sql=$(cat)
    case "$0 $*" in */kubectl*) [ "$(echo "$sql" | head -n 1)" = s3cret ] || exit 1; sql=$(echo "$sql" | tail -n +2) ;; esac
    echo "SQL $sql" >>"$LOG"
    [ -z "${DOWN:-}" ] || case $sql in *"$DOWN"*) exit 210 ;; esac
    case $sql in
      *"INSERT INTO"*) ;;
      *"SELECT host_name"*) printf 'ch-1\nch-2\n' ;;
      *system.clusters*) echo 2 ;;
      *nowInBlock64*) echo "SQL clocks" >>"$LOG"; printf '%b\n' "${CLOCKS:-0\t12\tch-1 A, ch-2 B}" ;;
      *"GROUP BY u"*) echo "${RAWGEN:-0}" ;;
      *"if(g = 0"*) printf '%b' "${HELD-ch-1\t1790000000\t2026-09-21 14:28:20\nch-2\t1790000000\t2026-09-21 14:28:20\n}" ;;
      *system.replicas*) printf '%b\n' "${STATE:-2\t1\t0}" ;;
      *system.processes*) printf '%b' "${RUNNING:-}" ;;
      *greatest*) _g=$(echo "$sql" | sed -n 's/.*toUInt64(\([0-9]*\)) + 1.*/\1/p'); [ -n "$_g" ] || exit 1
                  [ "$_g" -lt 1800000000 ] && echo "${GEN:-1800000000}" || echo $((_g + 1)) ;;
      *view*) _i=0; while [ $_i -lt "${SHOWN:-2}" ]; do _i=$((_i + 1)); printf 'ch-%s\t1800000000\t2027-01-15 08:15:00\n' $_i; done ;;
      *) echo "unexpected SQL: $sql" >&2; exit 1 ;;
    esac ;;
  ps*service=clickhouse-01*) case "$*" in *project=right*) echo c0ffee ;; esac ;;
  ps*service=connect*) printf '%b' "${CONNECT:-}" ;;
  ps*network=right_default*) printf 'right-kafka-1 apache/kafka:4\n%b' "${NETWORK:-}" ;;
  *spec.replicas*) printf %s "${REPLICAS:-0}" ;;
  *"get deployment"*) printf '%b\n' "${DEPLOYMENT:-deployment.apps/rel-connect}" ;;
  *component=connect*) printf '%b' "${PODS:-}" ;;
  *component=dlq-replay*) printf '%b' "${DLQ:-}" ;;
  *altinity.com/chi=rel\ *) printf 'chi-rel-0-0-0 chi-rel-0-1-0' ;;
  *"get secret rel-clickhouse-users"*) printf s3cret | base64 ;;
  *) echo "unexpected call: $*" >&2; exit 1 ;;
esac
SH2
    chmod +x "$tmp/bin/docker"; cp "$tmp/bin/docker" "$tmp/bin/kubectl"
    PATH="$tmp/bin:$PATH"; LOG="$tmp/log"; export PATH LOG
    unset COMPOSE_PROJECT_NAME CONNECT NETWORK REPLICAS PODS DLQ STATE RUNNING SHOWN DOWN GEN DEPLOYMENT HELD RAWGEN CLOCKS 2>/dev/null || true
    D="--docker --project right --confirm-seconds 1"
    H="--helm --namespace ns --release rel --confirm-seconds 1"
    inserted() { grep -q 'INSERT INTO sanzu.sink_generation' "$LOG"; }
    # refuse STATUS WHAT VAR=VALUE args...: that status, and no INSERT
    refuse() {
        _w=$1; _t=$2; _v=$3; shift 3
        : >"$LOG"
        # shellcheck disable=SC2163  # NAME=VALUE
        export "$_v"; run "$_w" "$_t" "$@"; unset "${_v%%=*}"
        ! inserted || fail "$_t: an INSERT was sent"
    }
    says() { grep -q -- "$1" "$tmp/err" || fail "$2: the message lacks '$1': $(cat "$tmp/err")"; }
    for s in $FSYNC; do grep -q "^[^-]*$s = 1" "$ROOT/clickhouse/migrations/0217_sink_generation.sql" || fail "0217 does not set $s = 1"; done
    raised() { # raised WHAT args...
        _t=$1; shift; : >"$LOG"
        run 0 "$_t" "$@"
        [ "$out" = 1800000000 ] || fail "$_t: stdout is '$out', want the generation alone"
        [ "$(grep -c 'INSERT INTO sanzu.sink_generation' "$LOG")" = 1 ] || fail "$_t: not exactly one INSERT"
        grep -q -- '--param_gen=1800000000 --param_wait=15 --param_reason=it is a test' "$LOG" || fail "$_t: wrong parameters: $(cat "$LOG")"
    }
    # shellcheck disable=SC2086  # $D and $H are lists of words
    {
        refuse 2 "no mode" X=1 --reason r
        refuse 2 "both modes" X=1 --docker --helm --reason r
        refuse 2 "no reason" X=1 $D
        refuse 2 "two-line reason" X=1 $D --reason "a
b"
        refuse 2 "bad wait" X=1 $D --reason r --wait-minutes 1h
        refuse 2 "wait too long" X=1 $D --reason r --wait-minutes 1441
        refuse 2 "no release" X=1 --helm --namespace ns --reason r
        raised "docker" $D --reason "it is a test"
        raised "helm" $H --reason "it is a test"
        ! grep -v '^SQL' "$LOG" | grep -q s3cret || fail "helm: the password is on a command line"
        for m in "$D" "$H"; do
            refuse 4 "INSERT running ($m)" "RUNNING=ch-2\tq1\t3\n" $m --reason r
            refuse 5 "table missing on a replica ($m)" "STATE=1\t1\t0" $m --reason r
            refuse 5 "one Keeper path per shard ($m)" "STATE=2\t2\t0" $m --reason r
            refuse 5 "read-only replica ($m)" "STATE=2\t1\t1" $m --reason r
            for q in system.clusters system.replicas system.processes greatest; do
                refuse 5 "$q fails ($m)" "DOWN=$q" $m --reason r
            done
            refuse 5 "generation beyond UInt32 ($m)" GEN=4294967296 $m --reason r
            refuse 0 "--check ($m)" X=1 $m --check
            says "ch-2.1790000000.2026-09-21 14:28:20" "--check ($m)"; says "compare 1790000000 with" "--check ($m)"
            refuse 0 "--check, never raised ($m)" "HELD=ch-1\t0\t0\nch-2\t0\t0\n" $m --check
            refuse 0 "--check, raw at the table's generation ($m)" RAWGEN=1790000000 $m --check
            refuse 5 "--check, one replica behind ($m)" "HELD=ch-1\t1790000000\t2026-09-21 14:28:20\nch-2\t0\t0\n" $m --check
            says "highest is 1790000000; behind: ch-2\." "--check, one replica behind ($m)"
            refuse 5 "--check, one replica does not answer ($m)" "HELD=ch-1\t1790000000\t2026-09-21 14:28:20\n" $m --check
            says "ch-1.1790000000" "--check, one replica down ($m)"; says "1 replica(s) do not answer.*ch-1 ch-2" "--check, one replica down ($m)"
            refuse 5 "--check, a raise was lost ($m)" RAWGEN=1790000001 $m --check
            says "generation 1790000001, but the table only shows 1790000000" "--check, a raise was lost ($m)"
            refuse 5 "--check, raw cannot be read ($m)" "DOWN=GROUP BY u" $m --check
            # the raise goes above raw; a raw that cannot be read is a warning, not a refusal
            : >"$LOG"; RAWGEN=1900000000; export RAWGEN; run 0 "raise above raw ($m)" $m --reason r; unset RAWGEN
            [ "$out" = 1900000001 ] && grep -q -- '--param_gen=1900000001 ' "$LOG" || fail "raise above raw ($m): got '$out', want 1900000001"
            ! grep -q WARN "$tmp/err" || fail "raise above raw ($m): a warning without a reason: $(cat "$tmp/err")"
            refuse 5 "raw at the end of UInt32 ($m)" RAWGEN=4294967295 $m --reason r
            DOWN="GROUP BY u"; export DOWN; raised "raise, raw cannot be read ($m)" $m --reason "it is a test"; unset DOWN
            says "WARN: cannot read the highest generation in raw" "raise, raw cannot be read ($m)"
            RAWGEN='\\N'; export RAWGEN; raised "raise, raw gives no number ($m)" $m --reason "it is a test"; unset RAWGEN
            says "WARN: cannot read" "raise, raw gives no number ($m)"
            # clocks: over 5 s a warning, over 60 s a refusal; a slow measurement is repeated, three in all
            for c in 0 5000; do
                CLOCKS="$c\t12\tch-1 A, ch-2 B"; export CLOCKS
                raised "clocks $c ms apart ($m)" $m --reason "it is a test"; ! grep -q WARN "$tmp/err" || fail "clocks $c ms apart ($m): a warning"
                run 0 "--check, clocks $c ms apart ($m)" $m --check; ! grep -q WARN "$tmp/err" || fail "--check, clocks $c ms apart ($m): a warning"
            done
            for c in 5001 10000 60000; do
                CLOCKS="$c\t12\tch-1 A, ch-2 B"; export CLOCKS
                raised "clocks $c ms apart ($m)" $m --reason "it is a test"; says "WARN.*$c ms.*ch-1 A, ch-2 B" "clocks $c ms apart ($m)"
                run 0 "--check, clocks $c ms apart ($m)" $m --check; says "WARN.*$c ms.*ch-1 A, ch-2 B" "--check, clocks $c ms apart ($m)"
            done
            for c in 60001 90000; do for a in "--reason r" --check; do
                refuse 5 "clocks $c ms apart ($m $a)" "CLOCKS=$c\t12\tch-1 A, ch-2 B" $m $a
                says "$c ms, over 60 s: ch-1 A, ch-2 B. Fix the clocks first" "clocks $c ms apart ($m $a)"
            done; done
            CLOCKS="0\t7000\tch-1 A, ch-2 B"; export CLOCKS; raised "slow clock query ($m)" $m --reason "it is a test"; unset CLOCKS
            says "WARN: reading the clocks took 7000 ms: they may differ by up to 14000 ms" "slow clock query ($m)"
            [ "$(grep -c '^SQL clocks' "$LOG")" = 3 ] || fail "slow clock query ($m): not measured three times"
            for a in "--reason r" --check; do refuse 5 "clocks cannot be read ($m $a)" DOWN=nowInBlock64 $m $a; done
            # what only --check looks at does not stop a raise: it is the repair
            HELD="ch-1\t1790000000\tx\nch-2\t0\t0\n" RAWGEN=1790000001; export HELD RAWGEN
            raised "raise with a replica behind ($m)" $m --reason "it is a test"; unset HELD RAWGEN
            SHOWN=1; export SHOWN; run 6 "one replica behind ($m)" $m --reason r; unset SHOWN
            DOWN="INSERT INTO"; export DOWN; run 6 "INSERT fails ($m)" $m --reason r; unset DOWN
        done
        refuse 3 "connect up" "CONNECT=right-connect-1\n" $D --reason r
        refuse 3 "--check, connect up" "CONNECT=right-connect-1\n" $D --check
        says "ch-1.1790000000" "--check while Connect runs"
        CONNECT="right-connect-1\n"; export CONNECT
        refuse 5 "--check, connect up, clocks 90 s apart" "CLOCKS=90000\t12\tch-1 A, ch-2 B" $D --check; unset CONNECT
        refuse 3 "--check, replicas 2" REPLICAS=2 $H --check
        says "ch-1.1790000000" "--check while Connect runs (helm)"
        refuse 3 "DLQ replay up" "NETWORK=lazy_wu sanzu-connect:0.2.0\n" $D --reason r
        refuse 5 "wrong project" X=1 --docker --project wrong --reason r
        refuse 3 "replicas 2" REPLICAS=2 $H --reason r
        refuse 3 "pod terminating" "PODS=pod/rel-connect-x\n" $H --reason r
        refuse 3 "replay job" "DLQ=pod/rel-dlq-replay-x\n" $H --reason r
        refuse 5 "two deployments" "DEPLOYMENT=deployment.apps/a-connect\ndeployment.apps/b-connect" $H --reason r
    }
}

live() {
    PROJECT=${COMPOSE_PROJECT_NAME:-}
    [ -n "$PROJECT" ] || [ ! -f "$ENV_FILE" ] || PROJECT=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$ENV_FILE" | tail -n 1)
    PROJECT=${PROJECT:-docker}
    compose() {
        # shellcheck disable=SC2046  # words
        set -- -f "$ROOT/deploy/docker/compose.yaml" $(for _f in ${COMPOSE_FILES:-}; do echo "-f $_f"; done) "$@"
        [ ! -f "$ENV_FILE" ] || set -- --env-file "$ENV_FILE" "$@"
        docker compose -p "$PROJECT" "$@"
    }
    chx() { _h=$1; shift; compose exec -T "$_h" clickhouse-client "$@" </dev/null; }
    q() { chx clickhouse-01 -q "$1"; }
    gens() { q "SELECT count(), uniqExact(g), max(g) FROM clusterAllReplicas('{cluster}', view(SELECT max(gen) AS g FROM sanzu.sink_generation)) FORMAT TSV" | tr '\t' ' '; }
    R="--docker --project $PROJECT"
    shows() { grep -cE "	[0-9]+	(0|[0-9]{4}-[0-9-]+ [0-9:]+)$" "$tmp/err" || true; }   # replicas in --check's table
    EXP=2001:db8:7f::1
    drop_rows() { for _t in flows flows_1m flows_5m flows_1h flows_distinct_5m flows_distinct_1h; do
        q "ALTER TABLE sanzu.${_t}_local ON CLUSTER '{cluster}' DELETE WHERE exporter_address = toIPv6('$EXP') SETTINGS mutations_sync = 2"; done; }
    done=0   # 1: the last generation raised is usable
    wait_up() { # wait until every replica answers and has joined Keeper
        _i=0
        until [ "$(q "SELECT count() FROM clusterAllReplicas('{cluster}', system.replicas) WHERE table = 'sink_generation' AND NOT is_readonly" 2>/dev/null)" = "$N" ]; do
            _i=$((_i + 1)); [ $_i -lt 60 ] || fail "the replicas are not back after 60 s"; sleep 1
        done
    }
    N=$(q "SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster')")
    SHARDS=$(q "SELECT uniqExact(shard_num) FROM system.clusters WHERE cluster = getMacro('cluster')")
    OTHER=clickhouse-02; [ "$SHARDS" = 1 ] || OTHER=clickhouse-03   # another shard when there is one
    # shellcheck disable=SC2064
    trap "compose start clickhouse-02 >/dev/null 2>&1 || true
          chx $OTHER -q 'SYSTEM START FETCHES sanzu.sink_generation' >/dev/null 2>&1 || true
          # a failed run may leave a generation that is usable only in 15 minutes: the sink would hold until then
          [ \"\$done\" = 1 ] || ( compose stop connect; wait_up; '$RAISE' --docker --project '$PROJECT' --reason 'test cleanup' --wait-minutes 0 ) >/dev/null 2>&1 || true
          drop_rows >/dev/null 2>&1 || true
          compose start connect >/dev/null 2>&1 || true
          rm -rf '$tmp'" EXIT

    got=$(q "SELECT count(), uniqExact(zookeeper_path), uniqExact(replica_name), any(total_replicas)
             FROM clusterAllReplicas('{cluster}', system.replicas) WHERE database = 'sanzu' AND table = 'sink_generation' FORMAT TSV" | tr '\t' ' ')
    [ "$got" = "$N 1 $N $N" ] || fail "sink_generation (replicas, Keeper paths, replica names, replicas in Keeper) is '$got', want '$N 1 $N $N'"

    # a raise is on disk before it counts, on every replica (ALTER ... MODIFY SETTING is not replicated)
    for s in $FSYNC; do
        got=$(q "SELECT countIf(position(engine_full, '$s = 1') > 0) FROM clusterAllReplicas('{cluster}', system.tables) WHERE database = 'sanzu' AND name = 'sink_generation'")
        [ "$got" = "$N" ] || fail "sink_generation has $s = 1 on $got of $N replicas"
    done

    # only the operator writes it: sanzu_ingest reads it on every replica (below) and is refused everything else
    for s in "INSERT INTO sanzu.sink_generation SELECT 4294967295, now(), now(), 'by sanzu_ingest'" \
             "ALTER TABLE sanzu.sink_generation DELETE WHERE 1" "TRUNCATE TABLE sanzu.sink_generation" "DROP TABLE sanzu.sink_generation"; do
        for h in clickhouse-01 "$OTHER"; do
            got=$(chx "$h" --user sanzu_ingest -q "$s" 2>&1) && fail "sanzu_ingest on $h was allowed: $s"
            case $got in *ACCESS_DENIED*) ;; *) fail "sanzu_ingest on $h: not refused for lack of a grant: $s: $got" ;; esac
        done
    done

    compose start connect >/dev/null 2>&1
    before=$(gens)
    # shellcheck disable=SC2086
    {
        run 3 "Connect runs" $R --reason test
        run 3 "--check while Connect runs" $R --check
        [ "$(shows)" = "$N" ] || fail "--check while Connect runs does not show all $N replicas: $(cat "$tmp/err")"
        compose stop connect >/dev/null 2>&1

        # An INSERT by sanzu_ingest on another replica that takes 15 s and stores nothing (sleepEachRow is 0)
        chx "$OTHER" --user sanzu_ingest --max_block_size 1 --max_threads 1 -q "INSERT INTO sanzu.schema_migrations
            SELECT 'never stored', now() FROM numbers(15) WHERE sleepEachRow(1) = 1" >/dev/null 2>"$tmp/ins" &
        ins=$!
        _i=0
        until [ "$(chx "$OTHER" -q "SELECT count() FROM system.processes WHERE user = 'sanzu_ingest' AND query_kind = 'Insert'")" != 0 ]; do
            _i=$((_i + 1)); [ $_i -lt 10 ] || fail "the slow INSERT did not start: $(cat "$tmp/ins")"; sleep 1
        done
        run 4 "an INSERT runs on $OTHER" $R --reason test
        wait "$ins" || fail "the slow INSERT failed: $(cat "$tmp/ins")"

        compose stop clickhouse-02 >/dev/null 2>&1
        run 5 "clickhouse-02 is down" $R --reason test
        run 5 "--check, clickhouse-02 is down" $R --check
        [ "$(shows)" = $((N - 1)) ] || fail "--check with a replica down does not show the other $((N - 1)): $(cat "$tmp/err")"
        compose start clickhouse-02 >/dev/null 2>&1
        wait_up
        run 0 "--check" $R --check
        [ "$(shows)" = "$N" ] || fail "--check does not show all $N replicas: $(cat "$tmp/err")"
        [ "$(gens)" = "$before" ] || fail "a refused raise or --check changed the generation: '$(gens)', was '$before'"

        t0=$(q "SELECT toUnixTimestamp(now())")
        run 0 "raise" $R --reason "it's a test: 100 % {x}"
        g1=$out
        [ "$g1" -ge "$t0" ] || fail "generation $g1 is below the unix time $t0"
        [ "$(gens)" = "$N 1 $g1" ] || fail "after the raise (replicas, generations, max) is '$(gens)', want '$N 1 $g1'"
        got=$(q "SELECT usable_from - at, reason FROM sanzu.sink_generation WHERE gen = $g1 FORMAT TSVRaw")
        [ "$got" = "$(printf "900\tit's a test: 100 %% {x}")" ] || fail "usable_from - at, reason: '$got'"
        # the sink's read, as its user; a replica with an empty table answers too, with 0
        got=$(chx clickhouse-01 --user sanzu_ingest -q "SELECT count(), countIf(g = $g1 AND u > t) FROM clusterAllReplicas('{cluster}', view(
            SELECT hostName() AS h, max(gen) AS g, argMax(usable_from, (gen, usable_from)) AS u, now() AS t FROM sanzu.sink_generation)) FORMAT TSV" | tr '\t' ' ')
        [ "$got" = "$N $N" ] || fail "the sink's read as sanzu_ingest (replicas, showing $g1): '$got', want '$N $N'"
        got=$(q "SELECT count(), sum(g) FROM clusterAllReplicas('{cluster}', view(SELECT hostName() AS h, max(gen) AS g FROM sanzu.sink_generation WHERE gen = 0)) FORMAT TSV" | tr '\t' ' ')
        [ "$got" = "$N 0" ] || fail "the read without rows gives (replicas, sum) '$got', want '$N 0'"

        chx "$OTHER" -q "SYSTEM STOP FETCHES sanzu.sink_generation"
        run 6 "$OTHER does not fetch" $R --reason test --confirm-seconds 5
        run 5 "--check, $OTHER behind" $R --check
        grep -q "behind: $(chx "$OTHER" -q "SELECT hostName()")\." "$tmp/err" || fail "--check does not name $OTHER as behind: $(cat "$tmp/err")"
        chx "$OTHER" -q "SYSTEM START FETCHES sanzu.sink_generation"
        run 0 "raise, usable at once" $R --reason "end of the test" --wait-minutes 0
        [ "$out" -gt "$g1" ] || fail "the second generation $out is not above $g1"
        [ "$(gens)" = "$N 1 $out" ] || fail "after the last raise: '$(gens)', want '$N 1 $out'"
        done=1
        run 0 "--check after the last raise" $R --check

        # a raise every replica lost: raw holds a unit of a higher generation than the table
        lost=$((g1 + 100000))
        q "INSERT INTO sanzu.flows_local (time_received, exporter_address, kafka_partition, kafka_offset, sanzu_unit)
           SELECT now() - 30 * 3600, toIPv6('$EXP'), 7774, 1, bitShiftLeft(toUInt64($lost), 32) + 1"
        run 5 "--check, raw is ahead of the table" $R --check
        grep -q "units of generation $lost" "$tmp/err" || fail "--check does not name the lost generation $lost: $(cat "$tmp/err")"
        done=0
        run 0 "raise above the lost generation" $R --reason "repair of a lost raise" --wait-minutes 0
        [ "$out" -gt "$lost" ] || fail "the repair raised to $out, not above the lost generation $lost"
        done=1
        run 0 "--check after the repair" $R --check
    }
}

case ${1:-} in
    static) static ;;
    live) live ;;
    *) echo "usage: tests/sink_generation.sh static|live" >&2; exit 2 ;;
esac
