#!/bin/sh
# clickhouse/rebuild_tables.sh. Quiet on success; non-zero with a reason on failure.
#   static  (make test) no stack: docker and kubectl are doubles with one directory of tables per server. A view cannot
#           be created before its table, and schema_migrations not while Keeper lists the old replica. The definitions
#           are those of a real server in what --definitions-from checks: engine, Keeper path, replica name.
#   live    tests/sink_generation.sh live with DESTROY_REPLICA=1 rebuilds a real server with it.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REBUILD="$ROOT/clickhouse/rebuild_tables.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' INT TERM
fail() { echo "rebuild_tables: FAIL: $*" >&2; exit 1; }

static() {
    mkdir "$tmp/bin"
    cat >"$tmp/bin/docker" <<'SH2'
#!/bin/sh
echo "$(basename "$0") $*" >>"$LOG"
case "$*" in
  *"exec -i "*)
    h=$(echo "$*" | sed 's/.*exec -i \([^ ]*\) .*/\1/'); sql=$(cat)
    case $0 in */kubectl) h=${h%-0}; [ "$(echo "$sql" | head -n 1)" = s3cret ] || exit 1; sql=$(echo "$sql" | tail -n +2) ;; esac
    echo "SQL $h $sql" >>"$LOG"
    case " ${DEAD:-} " in *" $h "*) exit 210 ;; esac
    shard=01; for x in ${SHARDS:-}; do [ "${x%=*}" != "$h" ] || shard=${x#*=}; done
    case $sql in
      *"AS own"*) printf '%b' "$LISTED" ;;
      *system.clusters*) printf '%b' "${NEAR-$A\n}" ;;
      *"getMacro('replica')"*) printf '%s\t%s\n' "${NAME:-$h}" "$shard" ;;
      *"getMacro('shard')"*) echo "${SHARD:-$shard}" ;;
      *"SELECT name FROM system.tables"*) while read -r t; do [ ! -e "$S/$h/$t" ] || echo "$t"; done <"$S/order" ;;
      "SELECT create_table_query"*) t=$(echo "$sql" | sed "s/.*name = '\([^']*\)'.*/\1/");
        k=TABLE p="/clickhouse/tables/{shard}/sanzu/$t" r='{replica}'
        case $t in sink_generation) p=/clickhouse/tables/global/sanzu/$t r='{shard}-{replica}' ;; esac
        [ "$t" != "${BADPATH%%=*}" ] || p=${BADPATH#*=}
        [ "$t" != "${BADNAME%%=*}" ] || r=${BADNAME#*=}
        e="ReplicatedMergeTree('$p', '$r')"
        case $t in flows) e="Distributed('{cluster}', 'sanzu', 'flows_local', rand())" ;; *_mv) k="MATERIALIZED VIEW" e="" ;; esac
        [ "$t" != "${BADENGINE%%=*}" ] || e=${BADENGINE#*=}
        printf 'CREATE %s sanzu.%s\n(\n    x UInt8\n)%s\n' "$k" "$t" "${e:+ ENGINE = $e}" ;;
      "CREATE DATABASE"*) ;;
      "SYSTEM DROP REPLICA '$B' FROM TABLE sanzu.schema_migrations") [ "$h" = "$A" ] && [ -z "${SESSION:-}" ] || exit 1; : >"$S/dropped" ;;
      "CREATE TABLE sanzu."*|"CREATE MATERIALIZED VIEW sanzu."*)
        [ "$h" = "$B" ] || { echo "created on $h" >&2; exit 1; }
        t=$(echo "$sql" | sed -n '1s/CREATE .* sanzu\.//p')
        [ "$(echo "$sql" | grep -c .)" = 4 ] || { echo "the definition lost its lines" >&2; exit 1; }
        [ "$t" != "${REFUSE:-}" ] || { echo "REPLICA_ALREADY_EXISTS" >&2; exit 1; }
        [ "$t" != schema_migrations ] || [ -e "$S/dropped" ] || [ "$shard" != 01 ] || { echo "REPLICA_ALREADY_EXISTS" >&2; exit 1; }
        [ "$t" != a_mv ] || [ -e "$S/$h/b_mv" ] || { echo "UNKNOWN_TABLE b_mv" >&2; exit 1; }
        : >"$S/$h/$t" ;;
      *) echo "unexpected SQL: $sql" >&2; exit 1 ;;
    esac ;;
  ps*service=clickhouse-0[1-4]*) case "$*" in *project=right*) echo "$*" | sed 's/.*service=\(clickhouse-0[0-9]\).*/\1/' ;; esac ;;
  ps*service=connect*) printf '%b' "${CONNECT:-}" ;;
  ps*network=right_default*) echo 'right-kafka-1 apache/kafka:4' ;;
  *spec.replicas*) echo 0 ;;
  *"get deployment"*) echo deployment.apps/rel-connect ;;
  *component=connect*) printf '%b' "${CONNECT:-}" ;;
  *component=dlq-replay*) ;;
  *altinity.com/chi=rel\ *) printf 'chi-rel-0-0-0 chi-rel-0-1-0' ;;
  *"get secret rel-clickhouse-users"*) printf s3cret | base64 ;;
  *) echo "unexpected call: $*" >&2; exit 1 ;;
esac
SH2
    chmod +x "$tmp/bin/docker"; cp "$tmp/bin/docker" "$tmp/bin/kubectl"
    unset COMPOSE_PROJECT_NAME DEAD NEAR NAME SHARD SESSION REFUSE CONNECT SHARDS LISTED BADPATH BADNAME BADENGINE 2>/dev/null || true
    PATH="$tmp/bin:$PATH" LOG="$tmp/log" S="" A="" B=""; export PATH LOG S A B
    BADPATH="" BADNAME="" BADENGINE=""; export BADPATH BADNAME BADENGINE
    ns=0
    world() { # $A has everything, $B nothing. a_mv needs b_mv, which comes later
        ns=$((ns + 1)); S="$tmp/s$ns"; mkdir "$S" "$S/$A" "$S/$B"
        for t in flows_1h_local flows_1m_local flows_5m_local flows_distinct_1h_local flows_distinct_5m_local flows_local schema_migrations sink_generation flows a_mv b_mv; do
            echo "$t" >>"$S/order"; : >"$S/$A/$t"; done
    }
    run() { # run WANT_STATUS WHAT VAR=VALUE args...
        _want=$1; _what=$2; _v=$3; shift 3; : >"$LOG"; _rc=0
        # shellcheck disable=SC2163  # NAME=VALUE
        export "$_v"; "$REBUILD" "$@" >"$tmp/out" 2>"$tmp/err" || _rc=$?; case $_v in BAD*) export "${_v%%=*}=" ;; *) unset "${_v%%=*}" ;; esac
        [ "$_rc" = "$_want" ] || fail "$_what: exit status $_rc, want $_want: $(cat "$tmp/err")"
        case $_want in [235]) ! grep -q '^SQL.*\(CREATE\|DROP\) ' "$LOG" || fail "$_what: refused, but something was done" ;; esac
        ! grep -qE 'DROP (TABLE|DATABASE)|TRUNCATE|DELETE' "$LOG" || fail "$_what: it removes something"
    }
    says() { tr '\n' ' ' <"$tmp/err" | grep -q -- "$1" || fail "$_what: the message lacks '$1': $(cat "$tmp/err")"; }
    same() { [ "$(ls "$S/$A")" = "$(ls "$S/$B")" ] || fail "$_what: $B has: $(echo $(ls "$S/$B"))"; }
    # shellcheck disable=SC2086  # $m is a list of words
    for m in "--docker --project right" "--helm --namespace ns --release rel"; do
        case $m in --docker*) A=clickhouse-01 B=clickhouse-02 ;; *) A=chi-rel-0-0 B=chi-rel-0-1 ;; esac
        world; run 0 "empty server ($m)" X=1 $m --server $B; same; says "OK: $B has all 11 tables"
        ! grep -v '^SQL' "$LOG" | grep -q s3cret || fail "$_what: the password is on a command line"
        run 0 "again ($m)" X=1 $m --server $B; says "nothing to do"; ! grep -q 'SQL.*\(CREATE\|DROP\) ' "$LOG" || fail "$_what: something was done"
        world; for t in flows_local schema_migrations; do : >"$S/$B/$t"; done
        run 0 "half of it is there ($m)" X=1 $m --server $B; same; [ ! -e "$S/dropped" ] || fail "$_what: a replica that is in use was dropped"
        world; run 1 "a table is refused ($m)" REFUSE=flows_1m_local $m --server $B; says "still missing on $B: flows_1m_local.*REPLICA_ALREADY_EXISTS"
        run 0 "repaired ($m)" X=1 $m --server $B; same
        world; run 1 "the old session is open ($m)" SESSION=1 $m --server $B; says "Wait a minute"
        world; run 3 "Connect runs ($m)" "CONNECT=connect-1\n" $m --server $B
        run 5 "the server is down ($m)" "DEAD=$B" $m --server $B; says "$B does not answer"
        run 5 "no other server in the shard ($m)" NEAR= $m --server $B; says "new shard.*--definitions-from"
        run 5 "the other one is of another shard ($m)" SHARD=02 $m --server $B
        run 5 "names differ ($m)" NAME=other $m --server $B
        world; mv "$S/$A/sink_generation" "$S/gone"; run 5 "the other one is not complete ($m)" X=1 $m --server $B; says "new shard.*--definitions-from"
        run 2 "no --server ($m)" X=1 $m
        run 2 "SQL in the name ($m)" X=1 $m --server "a'b"
    done
    # A new shard 02 with the servers B (empty, rebuilt here) and M (empty too); A is in shard 01 with another server O
    # shellcheck disable=SC2086
    for m in "--docker --project right" "--helm --namespace ns --release rel"; do
        case $m in
            --docker*) A=clickhouse-01 O=clickhouse-02 B=clickhouse-03 M=clickhouse-04 ;;
            *) A=chi-rel-0-0 O=chi-rel-0-1 B=chi-rel-1-0 M=chi-rel-1-1 ;;
        esac
        LISTED="$A\t0\n$O\t0\n$B\t1\n$M\t1\n" SHARDS="$B=02 $M=02" NEAR="$M\n"; export LISTED SHARDS NEAR
        new() { world; mkdir "$S/$O" "$S/$M"; }
        from="--definitions-from $A"
        untouched() { [ -z "$(ls "$S/$B")" ] || fail "$_what: something was created"; }
        new; run 5 "new shard, no option ($m)" X=1 $m --server $B; says "new shard.*--definitions-from"; untouched
        run 0 "new shard ($m)" X=1 $m --server $B $from; same; says "OK: $B has all 11 tables"; says "raise"
        ! grep -q 'DROP REPLICA' "$LOG" || fail "$_what: DROP REPLICA in this mode"
        run 0 "new shard, again ($m)" X=1 $m --server $B $from; says "nothing to do"
        new; run 1 "new shard, a table is refused ($m)" REFUSE=flows_local $m --server $B $from; says "still missing on $B: flows_local"
        ! grep -q 'DROP REPLICA' "$LOG" "$tmp/err" || fail "$_what: DROP REPLICA in this mode"
        run 0 "new shard, repaired ($m)" X=1 $m --server $B $from; same
        # the definitions: each bad one is refused before the first CREATE, whichever table it is
        for w in flows_1h_local flows_local schema_migrations; do
            new; run 5 "expanded path of $w ($m)" "BADPATH=$w=/clickhouse/tables/01/sanzu/$w" $m --server $B $from; says "sanzu.$w"; untouched
            run 5 "expanded replica of $w ($m)" "BADNAME=$w=$A" $m --server $B $from; says "sanzu.$w"; untouched
        done
        run 5 "a global path of a table that is not global ($m)" "BADPATH=flows_local=/clickhouse/tables/global/sanzu/flows_local" $m --server $B $from; says "sanzu.flows_local"
        run 5 "another path of sink_generation ($m)" "BADPATH=sink_generation=/clickhouse/tables/{shard}/sanzu/sink_generation" $m --server $B $from; says "sanzu.sink_generation"
        run 5 "sink_generation without the shard in the name ($m)" "BADNAME=sink_generation={replica}" $m --server $B $from; says "sanzu.sink_generation"
        run 5 "another engine with a Keeper path ($m)" "BADENGINE=flows=KeeperMap('/x')" $m --server $B $from; says "sanzu.flows"
        run 5 "a view with a table of its own ($m)" "BADENGINE=a_mv=ReplicatedMergeTree('/clickhouse/tables/01/x', '{replica}')" $m --server $B $from; says "sanzu.a_mv"
        run 5 "a replicated table without arguments ($m)" "BADENGINE=flows_local=ReplicatedMergeTree ORDER BY x" $m --server $B $from; says "sanzu.flows_local"
        untouched
        # the servers
        run 5 "the new server says shard 01 ($m)" "SHARDS=$M=02" $m --server $B $from; says "macro"
        export SHARDS="$B=02 $M=02"
        run 5 "a third shard's server says 02 too ($m)" "SHARDS=$B=02 $M=02 $O=02" $m --server $B $from; says "$O.*macro"
        export SHARDS="$B=02 $M=02"
        run 5 "the other server of the new shard says 03 ($m)" "SHARDS=$B=02 $M=03" $m --server $B $from; says "$M.*macro"
        export SHARDS="$B=02 $M=02"
        run 5 "a server of another shard is silent ($m)" "DEAD=$O" $m --server $B $from; says "$O does not answer"
        run 5 "the other server of the new shard is silent ($m)" "DEAD=$M" $m --server $B $from; says "$M does not answer"
        run 5 "HOST is in the same shard ($m)" X=1 $m --server $B --definitions-from $M; says "shard of $B"
        run 5 "HOST is the server itself ($m)" X=1 $m --server $B --definitions-from $B
        run 5 "HOST is not listed ($m)" X=1 $m --server $B --definitions-from other
        run 5 "the server is not listed ($m)" "LISTED=$A\t0\n$O\t0\n$M\t0\n" $m --server $B $from; says "lists no '$B'"
        export LISTED="$A\t0\n$O\t0\n$B\t1\n$M\t1\n"
        mv "$S/$A/flows_local" "$S/gone"; run 5 "HOST is not complete ($m)" X=1 $m --server $B $from; mv "$S/gone" "$S/$A/flows_local"
        run 3 "new shard, Connect runs ($m)" "CONNECT=connect-1\n" $m --server $B $from
        run 2 "SQL in HOST ($m)" X=1 $m --server $B --definitions-from "a'b"
        untouched
        cp "$S/$A"/* "$S/$M/"; run 5 "the new shard has a complete server ($m)" X=1 $m --server $B $from; says "$M.*without --definitions-from"; untouched
        unset LISTED SHARDS NEAR
    done
    # the first server is the rebuilt one: the definitions come from the second
    A=clickhouse-02 B=clickhouse-01; world; run 0 "clickhouse-01 is rebuilt" X=1 --docker --project right --server $B; same
    run 2 "no mode" X=1 --server $B
}

case ${1:-} in
    static) static ;;
    *) echo "usage: tests/rebuild_tables.sh static" >&2; exit 2 ;;
esac
