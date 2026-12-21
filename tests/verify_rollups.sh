#!/bin/sh
# clickhouse/verify_rollups.sh. Quiet on success; non-zero with a reason on failure.
#   static  (make test) no stack: docker and kubectl are doubles that answer from a scenario. Checks every exit
#           status, that a replica that does not answer or an empty range is never "OK", that only SELECTs are
#           sent, and that usage and output say what a sketch cannot show.
#   live    (make test-verify-rollups) the running Docker stack, one or two shards: rows of an exporter of its
#           own in an hour 30 h ago compare equal; then one difference per kind of table (short flows_1m,
#           doubled flows_5m, missing flows_1h, short sketches) is planted and each is reported with its sign,
#           on every replica that holds it; a sketch stored twice is not a difference; a replica down is
#           status 5. The rows are removed at the end.
# Env overrides: ENV_FILE (./.env), COMPOSE_FILES (extra -f files, e.g. deploy/docker/compose.2shard.yaml).
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
VERIFY="$ROOT/clickhouse/verify_rollups.sh"
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' INT TERM
fail() { echo "verify_rollups: FAIL: $*" >&2; exit 1; }
run() { # run WANT_STATUS WHAT args...: stdout in $out, stderr in $tmp/err
    _want=$1; _what=$2; shift 2; _rc=0
    out=$("$VERIFY" "$@" 2>"$tmp/err") || _rc=$?
    [ "$_rc" = "$_want" ] || fail "$_what: exit status $_rc, want $_want: $(cat "$tmp/err") $out"
}

static() {
    mkdir "$tmp/bin"
    # The double of both tools: ANSWER1 / ANSWER2, what the first and any later comparison returns; DOWN, the
    # SQL that fails. It logs its arguments and the SQL.
    cat >"$tmp/bin/docker" <<'SH2'
#!/bin/sh
echo "$(basename "$0") $*" >>"$LOG"
case "$*" in
  *exec*)
    sql=$(cat)
    case $0 in */kubectl) [ "$(echo "$sql" | head -n 1)" = s3cret ] || exit 1; sql=$(echo "$sql" | tail -n +2) ;; esac
    echo "SQL $sql" >>"$LOG"
    [ -z "${DOWN:-}" ] || case $sql in *"$DOWN"*) exit 210 ;; esac
    case $sql in
      # per table and Keeper path: a server, how many names Keeper lists, the names of no server that answered
      *"SELECT t.table"*) for _t in flows_1h flows_1m flows_5m flows_distinct_1h flows_distinct_5m flows; do
                              printf '%s_local\tch-1\t1\t\n%s_local\tch-20\t1\t\n' $_t $_t; done >"$LOG.k"
                          printf 'sink_generation\tch-1\t2\t\n' >>"$LOG.k"; sed "${KEEPER:-}" "$LOG.k" ;;
      *"SELECT rep, me"*) printf '%b' "${UP-ch-1\tch-1\t01\t7\t1\nch-20\tch-20\t02\t7\t0\n}" ;;
      *view*)
        n=$(cat "$COUNT"); echo $((n + 1)) >"$COUNT"
        if [ "$n" = 0 ]; then printf '%b' "$ANSWER1"; else printf '%b' "$ANSWER2"; fi ;;
      *"formatDateTime(toDateTime("*) echo "hour $(echo "$sql" | sed 's/.*toDateTime(\([0-9]*\)).*/\1/')" ;;
      *"SELECT host_name"*) printf "${HOSTS:-ch-1\nch-2\n}" ;;
      # the hours given are 1800000000 .. +2 h; now is 5 h, the 6-day limit NOTBEFORE
      *timezone*) printf '%s\t%s\t1800018000\t%s\tUTC\n' "${FIRST:-1800000000}" "${END:-1800007200}" "${NOTBEFORE:-1799500000}" ;;
      *) echo "unexpected SQL: $sql" >&2; exit 1 ;;
    esac ;;
  ps*service=clickhouse-01*) case "$*" in *project=right*) echo c0ffee ;; esac ;;
  *"get deployment"*) echo deployment.apps/rel-connect ;;
  *altinity.com/chi=rel\ *) printf 'chi-rel-0-0-0 chi-rel-0-1-0' ;;
  *"get secret rel-clickhouse-users"*) printf s3cret | base64 ;;
  *) echo "unexpected call: $*" >&2; exit 1 ;;
esac
SH2
    chmod +x "$tmp/bin/docker"; cp "$tmp/bin/docker" "$tmp/bin/kubectl"
    unset COMPOSE_PROJECT_NAME DOWN FIRST END NOTBEFORE HOSTS UP KEEPER 2>/dev/null || true
    PATH="$tmp/bin:$PATH" LOG="$tmp/log" COUNT="$tmp/count"; export PATH LOG COUNT
    OK='#\tch-1\t10\t7\t0\t0\t0\n#\tch-2\t10\t7\t0\t0\t0\n'
    NONE='#\tch-1\t0\t0\t0\t0\t0\n#\tch-2\t0\t0\t0\t0\t0\n'
    ADD='2027-01-15 08:00:00\tch-1\tflows_5m\t::1\t-3\t-30\t-3\n'
    SK='2027-01-15 08:00:00\tch-1\tflows_distinct_1h\t::1\t4\t0\t0\n'
    t() { # t STATUS WHAT ANSWER1 ANSWER2 args...
        _s=$1; _w=$2; ANSWER1=$3; ANSWER2=$4; export ANSWER1 ANSWER2; shift 4
        : >"$LOG"; echo 0 >"$COUNT"
        run "$_s" "$_w" "$@" --recheck-seconds 0
    }
    has() { grep -q -- "$1" "$tmp/err" || fail "$2: the message lacks '$1': $(cat "$tmp/err")"; }
    F="2027-01-15 08:00" T="2027-01-15 10:00"
    t 2 "no mode" "$OK" "$OK" --from "$F" --to "$T"
    t 2 "both modes" "$OK" "$OK" --docker --helm --from "$F" --to "$T"
    t 2 "no --to" "$OK" "$OK" --docker --from "$F"
    t 2 "half an hour" "$OK" "$OK" --docker --from "2027-01-15 08:30" --to "$T"
    t 2 "SQL in --from" "$OK" "$OK" --docker --from "2027-01-15 08:00' OR 1" --to "$T"
    for m in "--docker --project right" "--helm --namespace ns --release rel"; do
        # shellcheck disable=SC2086
        {
        t 0 "equal ($m)" "$OK" "$OK" $m --from "$F" --to "$T"
        [ -z "$out" ] || fail "equal ($m): stdout is '$out'"
        has "OK: .* 2 hour(s), 40 raw rows over 2 replica" "equal ($m)"; has "never a double" "equal ($m)"
        ! grep -v '^SQL' "$LOG" | grep -q s3cret || fail "the password is on a command line"
        ! grep -iE '^SQL *(INSERT|ALTER|DELETE|TRUNCATE|DROP|SYSTEM|CREATE|OPTIMIZE)' "$LOG" || fail "not read-only ($m)"
        for x in flows_1m flows_5m flows_1h flows_distinct_5m flows_distinct_1h; do
            grep -q "FROM sanzu.${x}_local" "$LOG" || fail "$x is not compared ($m)"
        done
        t 5 "a replica down, no flag ($m)" '#\tch-1\t10\t7\t0\t0\t0\n' "" $m --from "$F" --to "$T"
        DOWN=view; export DOWN; t 5 "the comparison fails, no flag ($m)" "$OK" "$OK" $m --from "$F" --to "$T"; unset DOWN
        has "dropped-replica HOST.*lost for good" "the comparison fails, no flag ($m)"
        # --dropped-replica: the conditions are those of raise_generation.sh (operator_lib.sh), tested there one by one
        HOSTS="ch-1\nch-2\nch-20\n"; export HOSTS
        L="$m --dropped-replica ch-2"
        t 0 "a server lost for good ($m)" "$OK" "$OK" $L --from "$F" --to "$T"; has "OK: .*over 2 replica.*Left out: ch-2" "lost ($m)"
        grep -q "skip_unavailable_shards = 1.*max_threads = 2" "$LOG" || fail "lost ($m): the comparison needs the lost server"
        t 1 "lost, a rollup differs ($m)" "$ADD$OK" "$ADD$OK" $L --from "$F" --to "$T"; has "Left out: ch-2" "lost, a rollup differs ($m)"
        t 5 "lost, a second one silent ($m)" '#\tch-1\t10\t7\t0\t0\t0\n' "" $L --from "$F" --to "$T"; has "1 of 2 replicas answered" "lost, silent ($m)"
        t 5 "lost, it answers after all ($m)" "#lost\tch-2\t0\t0\t0\t0\t0\n#\tch-1\t10\t7\t0\t0\t0\n" "" $L --from "$F" --to "$T"; has "ch-2 answers" "lost, answers ($m)"
        KEEPER='1s/$/ch-2/'; export KEEPER; t 5 "lost, still in Keeper ($m)" "$OK" "$OK" $L --from "$F" --to "$T"; unset KEEPER
        has "SYSTEM DROP REPLICA 'ch-2'" "lost, still in Keeper ($m)"
        t 2 "the flag twice ($m)" "$OK" "$OK" $L --dropped-replica ch-1 --from "$F" --to "$T"
        unset HOSTS
        t 1 "a rollup differs ($m)" "$ADD$OK" "$ADD$OK" $m --from "$F" --to "$T"
        echo "$out" | grep -q 'flows_5m.*-3.*-30.*-3' || fail "the difference is not printed: $out"
        has "DIFFERENT: 2 difference(s) in 2 of 2" "a rollup differs ($m)"; has "never a double" "a rollup differs ($m)"
        ! grep -q "Only the sketches" "$tmp/err" || fail "a rollup difference called a sketch one"
        t 1 "only a sketch differs ($m)" "$SK$OK" "$SK$OK" $m --from "$F" --to "$T"
        has "Only the sketches differ" "sketch ($m)"
        t 0 "gone at the second look ($m)" "$ADD$OK" "$OK" $m --from "$F" --to "$T"
        t 5 "still changing ($m)" "$ADD$OK" "$SK$OK" $m --from "$F" --to "$T"
        # an hour without any row is never OK, also when another hour has rows, and it is named
        t 4 "no rows at all ($m)" "$NONE" "$NONE" $m --from "$F" --to "$T"; has "hour 1800000000" "no rows ($m)"; has "hour 1800003600" "no rows ($m)"
        ! grep -q "OK:" "$tmp/err" || fail "no rows at all ($m): it says OK"
        t 4 "the second hour is empty ($m)" "$OK" "$NONE" $m --from "$F" --to "$T"; has "hour 1800003600" "second empty ($m)"
        ! grep -q "hour 1800000000" "$tmp/err" || fail "an hour with rows is called empty ($m)"
        t 4 "the first hour is empty ($m)" "$NONE" "$OK" $m --from "$F" --to "$T"; has "hour 1800000000" "first empty ($m)"
        t 0 "rows on one shard only ($m)" '#\tch-1\t10\t7\t0\t0\t0\n#\tch-2\t0\t0\t0\t0\t0\n' "$OK" $m --from "$F" --to "$T"
        t 5 "one replica answers ($m)" '#\tch-1\t10\t7\t0\t0\t0\n' "$OK" $m --from "$F" --to "$T"
        for DOWN in system.clusters timezone view; do export DOWN; t 5 "$DOWN fails ($m)" "$OK" "$OK" $m --from "$F" --to "$T"; done; unset DOWN
        END=1800000000; export END; t 2 "empty range ($m)" "$OK" "$OK" $m --from "$F" --to "$F"; unset END
        END=1800021600; export END; t 2 "open hour ($m)" "$OK" "$OK" $m --from "$F" --to "$T"; unset END
        NOTBEFORE=1800000001; export NOTBEFORE; t 2 "too old ($m)" "$OK" "$OK" $m --from "$F" --to "$T"; unset NOTBEFORE
        }
    done
    t 5 "wrong project" "$OK" "$OK" --docker --project wrong --from "$F" --to "$T"
    "$VERIFY" --help | tr '\n' ' ' | grep -q "cannot show a double" || fail "--help does not say that a sketch cannot show a double"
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
    q() { compose exec -T clickhouse-01 clickhouse-client --user default -q "$1" </dev/null; }
    TABLES="flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local"
    start=$(date +%s)
    EXP=$(printf '2001:db8:7e:%x::1' $((start % 65536)))
    del() { q "ALTER TABLE sanzu.$1 ON CLUSTER '{cluster}' DELETE WHERE exporter_address = toIPv6('$EXP') $2 SETTINGS mutations_sync = 2" >/dev/null; }
    # shellcheck disable=SC2064
    trap "compose start clickhouse-02 >/dev/null 2>&1 || true
          sleep 5; for t in $TABLES; do del \$t '' 2>/dev/null || true; done; rm -rf '$tmp'" EXIT
    H=$((start / 3600 * 3600 - 30 * 3600))
    from=$(q "SELECT formatDateTime(toDateTime($H), '%Y-%m-%d %H:00')"); to=$(q "SELECT formatDateTime(toDateTime($H + 7200), '%Y-%m-%d %H:00')")
    v() { run "$1" "$2" --docker --project "$PROJECT" --from "$from" --to "$to" --recheck-seconds 2; }
    # through sanzu.flows, so on every shard; 4000 rows, 2 hours, more addresses than fit in a small exact set
    q "INSERT INTO sanzu.flows (time_received, exporter_address, in_if_index, out_if_index, src_addr, dst_addr, bytes, packets, kafka_partition, kafka_offset)
       SELECT $H + number % 7200, toIPv6('$EXP'), number % 3, 9, toIPv6(concat('2001:db8:1::', hex(toUInt16(number)))),
              toIPv6(concat('2001:db8:2::', hex(toUInt16(number % 700)))), 100, 1, 7772, number
       FROM numbers(4000) SETTINGS distributed_foreground_insert = 1"
    N=$(q "SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster')")
    i=0
    until [ "$(q "SELECT countIf(n > 0) FROM clusterAllReplicas('{cluster}', view(SELECT count() AS n FROM sanzu.flows_distinct_1h_local WHERE exporter_address = toIPv6('$EXP')))")" = "$N" ]; do
        i=$((i + 1)); [ $i -lt 60 ] || fail "the rows are not on every replica after 60 s"; sleep 1
    done
    v 0 "planted rows, nothing wrong"

    q "INSERT INTO sanzu.flows_distinct_1h_local SELECT * FROM sanzu.flows_distinct_1h_local WHERE exporter_address = toIPv6('$EXP') SETTINGS deduplicate_insert = 'disable'"
    v 0 "a sketch stored twice"

    first="AND time_received < toDateTime($H + 3600)"
    del flows_1m_local "$first AND in_if_index = 0"
    q "INSERT INTO sanzu.flows_5m_local SELECT * FROM sanzu.flows_5m_local WHERE exporter_address = toIPv6('$EXP') $first SETTINGS deduplicate_insert = 'disable'"
    del flows_1h_local "$first"
    del flows_distinct_5m_local "$first AND in_if_index = 0"
    del flows_distinct_1h_local "$first"
    compose exec -T clickhouse-02 clickhouse-client -q "SYSTEM SYNC REPLICA sanzu.flows_5m_local" </dev/null
    v 1 "one difference per table"
    got=$(printf '%s\n' "$out" | awk -F'\t' -v e="$EXP" 'NR > 1 && $4 == e {print $3, ($5 > 0 ? "short" : "over")}' | sort -u | tr '\n' ';')
    want="flows_1h short;flows_1m short;flows_5m over;flows_distinct_1h short;flows_distinct_5m short;"
    [ "$got" = "$want" ] || fail "differences found: '$got', want '$want': $out"
    ! printf '%s\n' "$out" | tail -n +2 | grep -v "^$(q "SELECT toDateTime($H)")" || fail "a difference in the second hour, where nothing was planted"
    r=$(printf '%s\n' "$out" | awk -F'\t' -v e="$EXP" 'NR > 1 && $4 == e && $3 == "flows_1h" {print $2}' | sort -u | grep -c .)
    [ "$r" = "$N" ] || fail "flows_1h reported on $r replica(s), want $N"

    compose stop clickhouse-02 >/dev/null 2>&1
    v 5 "clickhouse-02 is down"
}

case ${1:-} in
    static) static ;;
    live) live ;;
    *) echo "usage: tests/verify_rollups.sh static|live" >&2; exit 2 ;;
esac
