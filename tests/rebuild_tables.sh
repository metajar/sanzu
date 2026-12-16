#!/bin/sh
# clickhouse/rebuild_tables.sh. Quiet on success; non-zero with a reason on failure.
#   static  (make test) no stack: docker and kubectl are doubles with one directory of tables per server. A view cannot
#           be created before its table, and schema_migrations not while Keeper lists the old replica.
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
    case $sql in
      *system.clusters*) printf '%b' "${NEAR-$A\n}" ;;
      *"getMacro('replica')"*) printf '%s\t%s\n' "${NAME:-$h}" 01 ;;
      *"getMacro('shard')"*) echo "${SHARD:-01}" ;;
      *"SELECT name FROM system.tables"*) while read -r t; do [ ! -e "$S/$h/$t" ] || echo "$t"; done <"$S/order" ;;
      "SELECT create_table_query"*) t=$(echo "$sql" | sed "s/.*name = '\([^']*\)'.*/\1/"); printf 'CREATE TABLE sanzu.%s\n(\n    x UInt8\n)\n' "$t" ;;
      "CREATE DATABASE"*) ;;
      "SYSTEM DROP REPLICA '$B' FROM TABLE sanzu.schema_migrations") [ "$h" = "$A" ] && [ -z "${SESSION:-}" ] || exit 1; : >"$S/dropped" ;;
      "CREATE TABLE sanzu."*)
        [ "$h" = "$B" ] || { echo "created on $h" >&2; exit 1; }
        t=$(echo "$sql" | sed -n '1s/CREATE TABLE sanzu\.//p')
        [ "$(echo "$sql" | grep -c .)" = 4 ] || { echo "the definition lost its lines" >&2; exit 1; }
        [ "$t" != "${REFUSE:-}" ] || { echo "REPLICA_ALREADY_EXISTS" >&2; exit 1; }
        [ "$t" != schema_migrations ] || [ -e "$S/dropped" ] || { echo "REPLICA_ALREADY_EXISTS" >&2; exit 1; }
        [ "$t" != a_mv ] || [ -e "$S/$h/b_mv" ] || { echo "UNKNOWN_TABLE b_mv" >&2; exit 1; }
        : >"$S/$h/$t" ;;
      *) echo "unexpected SQL: $sql" >&2; exit 1 ;;
    esac ;;
  ps*service=clickhouse-0[123]*) case "$*" in *project=right*) echo "$*" | sed 's/.*service=\(clickhouse-0[0-9]\).*/\1/' ;; esac ;;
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
    unset COMPOSE_PROJECT_NAME DEAD NEAR NAME SHARD SESSION REFUSE CONNECT 2>/dev/null || true
    PATH="$tmp/bin:$PATH" LOG="$tmp/log" S="" A="" B=""; export PATH LOG S A B
    ns=0
    world() { # $A has everything, $B nothing. a_mv needs b_mv, which comes later
        ns=$((ns + 1)); S="$tmp/s$ns"; mkdir "$S" "$S/$A" "$S/$B"
        for t in flows_1h_local flows_1m_local flows_5m_local flows_distinct_1h_local flows_distinct_5m_local flows_local schema_migrations sink_generation flows a_mv b_mv; do
            echo "$t" >>"$S/order"; : >"$S/$A/$t"; done
    }
    run() { # run WANT_STATUS WHAT VAR=VALUE args...
        _want=$1; _what=$2; _v=$3; shift 3; : >"$LOG"; _rc=0
        # shellcheck disable=SC2163  # NAME=VALUE
        export "$_v"; "$REBUILD" "$@" >"$tmp/out" 2>"$tmp/err" || _rc=$?; unset "${_v%%=*}"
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
        run 5 "no other server in the shard ($m)" NEAR= $m --server $B
        run 5 "the other one is of another shard ($m)" SHARD=02 $m --server $B
        run 5 "names differ ($m)" NAME=other $m --server $B
        world; mv "$S/$A/sink_generation" "$S/gone"; run 5 "the other one is not complete ($m)" X=1 $m --server $B
        run 2 "no --server ($m)" X=1 $m
        run 2 "SQL in the name ($m)" X=1 $m --server "a'b"
    done
    # the first server is the rebuilt one: the definitions come from the second
    A=clickhouse-02 B=clickhouse-01; world; run 0 "clickhouse-01 is rebuilt" X=1 --docker --project right --server $B; same
    run 2 "no mode" X=1 --server $B
}

case ${1:-} in
    static) static ;;
    *) echo "usage: tests/rebuild_tables.sh static" >&2; exit 2 ;;
esac
