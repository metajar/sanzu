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
#           DESTROY_REPLICA=1 adds a last step: the last server is removed WITH ITS VOLUMES (a stack for tests only);
#           --dropped-replica is refused until the printed SYSTEM DROP REPLICA commands have run, then the raise and
#           verify_rollups.sh go on without it; the server is rebuilt empty, clickhouse/rebuild_tables.sh
#           creates its tables and --check passes again.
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
    # LESS: the queries that contain it are answered by one server only, not two
    n=2; [ -z "${LESS:-}" ] || case $sql in *"$LESS"*) n=1 ;; esac
    case $sql in   # without the flag nobody may be left out; with it every answer is checked for the lost server
      *"SELECT rep, me"*|*"SELECT t.table"*|*"if(g = 0"*|*"AS names FROM system.tables"*) ;;
      *"skip_unavailable_shards = 1"*) case $sql in *"throwIf(rep = 'ch-2',"*) ;; *) echo "not guarded: $sql" >&2; exit 99 ;; esac ;;
      *clusterAllReplicas*) [ -z "${LOSTMODE:-}" ] || { echo "needs the lost server: $sql" >&2; exit 99; } ;;
    esac
    case $sql in
      *"INSERT INTO"*) ;;
      *"LIMIT 4 BY"*) printf '%b' "${HOURS-$(hour 0 0 100 11 12)}" ;;       # the last units of every partition
      *"AS names FROM system.tables"*) printf '%b' "${BACK:-}" ;;   # what a server lacks that came back empty, its rows
      # per table and Keeper path: a server, how many names Keeper lists, the names of no server that answered
      *"SELECT t.table"*) for _t in flows_1h flows_1m flows_5m flows_distinct_1h flows_distinct_5m flows; do
                              printf '%s_local\tch-1\t1\t\n%s_local\tch-20\t1\t\n' $_t $_t; done >"$LOG.k"
                          printf 'sink_generation\tch-1\t2\t\n' >>"$LOG.k"; sed "${KEEPER:-}" "$LOG.k" ;;
      *"SELECT rep, me"*) printf '%b' "${UP-ch-1\tch-1\t01\t7\t1\nch-20\tch-20\t02\t7\t0\n}" ;;
      *"SELECT host_name"*) printf "${HOSTS:-ch-1\nch-2\n}" ;;
      *nowInBlock64*) echo "SQL clocks" >>"$LOG"; printf '%b\t%s\n' "${CLOCKS:-0\t12\tch-1 A, ch-2 B}" $n ;;
      *"GROUP BY u"*) printf '%s\t%s\n' $n "${RAWGEN:-0}" ;;
      *"if(g = 0"*) printf '%b' "${HELD-ch-1\t1790000000\t2026-09-21 14:28:20\nch-2\t1790000000\t2026-09-21 14:28:20\n}" ;;
      # per server: its read-only tables. RO: those of the last server
      *"AS ro))"*) printf 'ch-1\t\n'; [ $n = 1 ] || printf 'ch-2%s\t%s\n' "${LOSTMODE:+0}" "${RO:-}" ;;
      *system.replicas*) printf '%b\n' "${STATE:-2\t1\t0}" ;;
      *system.processes*) printf 'ch-1\t\n'; [ $n = 1 ] || printf '%b' "${RUNNING:-ch-2\t\n}" ;;
      *greatest*) _g=$(echo "$sql" | sed -n 's/.*toUInt64(\([0-9]*\)) + 1.*/\1/p'); [ -n "$_g" ] || exit 1
                  [ "$_g" -lt 1800000000 ] && _g=${GEN:-1800000000} || _g=$((_g + 1)); printf '%s\t%s\n' $n $_g ;;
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
    cat >"$tmp/bin/hour" <<'SH2'
#!/bin/sh
# hour PARTITION GENERATION OFFSET FROM TO [OLD [REPLICAS]]: a line of the answer; the hours are of 2026-12-16, TO may be over 24
t() { d=16 h=$1; [ "$h" -lt 24 ] || { d=17; h=$((h - 24)); }; printf '2026-12-%s %02d:00' $d "$h"; }
printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\tUTC\tx\tx\n' "${7:-2}" $1 $2 $3 $((1797379200 + $4 * 3600)) $((1797379200 + $5 * 3600)) "$(t $4)" "$(t $5)" "${6:-0}"
SH2
    chmod +x "$tmp/bin/docker" "$tmp/bin/hour"; cp "$tmp/bin/docker" "$tmp/bin/kubectl"
    PATH="$tmp/bin:$PATH"; LOG="$tmp/log"; export PATH LOG
    unset COMPOSE_PROJECT_NAME CONNECT NETWORK REPLICAS PODS DLQ STATE RO RUNNING SHOWN DOWN GEN DEPLOYMENT HELD RAWGEN CLOCKS HOSTS UP KEEPER LESS LOSTMODE HOURS BACK 2>/dev/null || true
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
            refuse 4 "INSERT running ($m)" "RUNNING=ch-2\tq1 3\n" $m --reason r
            refuse 5 "table missing on a replica ($m)" "STATE=1\t1\t0" $m --reason r
            refuse 5 "one Keeper path per shard ($m)" "STATE=2\t2\t0" $m --reason r
            refuse 5 "read-only replica ($m)" "STATE=2\t1\t1" $m --reason r
            for a in "--reason r" --check; do
                for t in flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local sink_generation; do
                    refuse 5 "$t read-only ($m $a)" "RO=$t" $m $a; says "^  ch-2: $t\$" "$t read-only ($m $a)"
                    grep -F "AS ro))" -B 2 "$LOG" | grep -q "is_readonly AND table IN (.*'$t'" || fail "the query for read-only tables does not ask for $t"
                done
                refuse 5 "two tables read-only ($m $a)" "RO=flows_1m_local flows_local" $m $a; says "^  ch-2: flows_1m_local flows_local\$" "two tables read-only ($m $a)"
                says "SYSTEM RESTORE REPLICA" "two tables read-only ($m $a)"; ! grep -q "^  ch-1:" "$tmp/err" || fail "two tables read-only: ch-1 is named too"
                refuse 5 "read-only tables: one server silent ($m $a)" "LESS=AS ro))" $m $a; says "cannot read system.replicas on all 2" "read-only tables: one server silent ($m $a)"
                refuse 5 "read-only tables cannot be read ($m $a)" "DOWN=AS ro))" $m $a
            done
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
        # After a raise: the command that compares the rollups, for the hours of the last rows stored, not those of the clock
        commands() { sed -n 's/^  clickhouse/clickhouse/p' "$tmp/err"; }
        hours() { # hours WHAT ROWS FROM TO [FROM TO...]: these ranges, one command each; the last one for --caught-up
            _t=$1; HOURS=$2; export HOURS; shift 2; raised "$_t" $m --reason "it is a test"; unset HOURS
            : >"$tmp/want"; _l=""
            while [ $# -gt 0 ]; do _l="--from '$1' --to '$2'"; echo "clickhouse/verify_rollups.sh $m2 $_l" >>"$tmp/want"; shift 2; done
            { echo "clickhouse/replay_offsets.sh $m2 --caught-up $_l"; cat "$tmp/want"; } >"$tmp/want2"
            commands | cmp -s - "$tmp/want2" || fail "$_t ($m2): the commands are: $(commands), want: $(cat "$tmp/want2")"
        }
        unknown() { # unknown WHAT VAR=VALUE WHY: the raise is as good, and no hour is printed as known
            # shellcheck disable=SC2163  # NAME=VALUE
            export "$2"; raised "$1" $m --reason "it is a test"; unset "${2%%=*}"
            says "WARN: these hours are NOT KNOWN: $3" "$1"
            [ "$(commands)" = "clickhouse/replay_offsets.sh $m2 --caught-up --from 'FROM' --to 'TO'
clickhouse/verify_rollups.sh $m2 --from 'FROM' --to 'TO'" ] || fail "$1 ($m2): the commands are: $(commands)"
            ! grep -q "From 2026" "$tmp/err" || fail "$1: a guessed hour"
        }
        d=2026-12-16
        for m in "$D" "$H --chi rel --secret rel-clickhouse-users"; do
            case $m in --docker*) m2="--docker --project right" ;; *) m2="--helm --namespace ns --release rel --chi rel --secret rel-clickhouse-users" ;; esac
            # Connect was stopped at 14:20 with a backlog: its last rows are of 11:xx
            hours "backlog" "$(hour 0 0 5000 11 12)\n$(hour 1 0 7000 11 12)\n" "$d 11:00" "$d 12:00"
            says "From 2027-01-15 08:15:00 on" "backlog: the generation is usable later"
            says "Status 0: these hours are done, also if this raise followed a rebuild" "backlog: where it ends"
            says "Status 1: stop Connect, rebuild.*raise again, start Connect" "backlog: how to rebuild"
            hours "the hour has not ended when the generation is usable" "$(hour 0 0 5000 11 12 | sed 's/2026-12-16 12/2027-01-15 12/')" "$d 11:00" "2027-01-15 12:00"
            says "From 2027-01-15 12:00:00 on" "the hour has not ended"
            hours "one partition is behind" "$(hour 0 0 5000 11 12)\n$(hour 1 0 7000 14 15)\n" "$d 11:00" "$d 12:00" "$d 14:00" "$d 15:00"
            hours "ranges that touch" "$(hour 0 0 5000 12 13)\n$(hour 1 0 7000 10 12)\n$(hour 2 0 7000 10 11)\n" "$d 10:00" "$d 13:00"
            hours "over midnight" "$(hour 0 0 5000 23 24)\n$(hour 0 0 5500 24 25)\n" "$d 23:00" "2026-12-17 01:00"
            hours "a day that ended long ago" "$(hour 0 0 5000 1 2)\n$(hour 0 0 25000 11 12)\n" "$d 11:00" "$d 12:00"
            hours "in the last 20000 records" "$(hour 0 0 5001 9 10)\n$(hour 0 0 25000 11 12)\n" "$d 09:00" "$d 10:00" "$d 11:00" "$d 12:00"
            hours "the last raise began a replay" "$(hour 0 0 900000 14 15)\n$(hour 0 1790000000 100000 3 4)\n" "$d 03:00" "$d 04:00"
            hours "over 6 days ago, next to newer ones" "$(hour 0 0 5000 1 2 1)\n$(hour 1 0 5000 11 12)\n" "$d 11:00" "$d 12:00"
            unknown "the hours cannot be read" "DOWN=LIMIT 4 BY" "the query failed"
            unknown "raw is empty" "HOURS=" "raw shows no row"
            unknown "one replica is silent" "HOURS=$(hour 0 0 5000 11 12 0 1)" "not every replica answered"
            unknown "nonsense" "HOURS=2\t0\t0\t100\tx\ty" "not every replica answered"
            unknown "all over 6 days ago" "HOURS=$(hour 0 0 5000 1 2 1)" "the last rows in raw are older"
        done
        run 0 "--check" $D --check; ! grep -q NEXT "$tmp/err" || fail "--check prints what follows a raise"
        # --dropped-replica: ch-2 of ch-1, ch-2, ch-20 is lost; every condition that fails is a refusal without an INSERT
        HOSTS="ch-1\nch-2\nch-20\n" LOSTMODE=1; export HOSTS LOSTMODE
        for m in "$D" "$H"; do
            L="$m --dropped-replica ch-2"
            raise_lost() { # raise_lost WHAT: exactly one INSERT, and the reason names the server
                : >"$LOG"; run 0 "$1" $L --reason "it is a test"; [ "$out" = 1800000000 ] || fail "$1: stdout is '$out'"
                [ "$(grep -c 'INSERT INTO sanzu.sink_generation' "$LOG")" = 1 ] || fail "$1: not exactly one INSERT"
                grep -q -- '--param_reason=it is a test (without ch-2)' "$LOG" || fail "$1: the reason does not name the server: $(cat "$LOG")"
            }
            lost() { # lost WHAT VAR=VALUE MESSAGE: refused, for a raise and for --check
                for a in "--reason r" --check; do
                    refuse 5 "$1 ($m $a)" "$2" $L $a; says "$3" "$1 ($m $a)"
                    HOSTS="ch-1\nch-2\nch-20\n"; export HOSTS   # refuse unsets what it was given
                done
            }
            raise_lost "a server lost for good ($m)"; says "going on without ch-2.*other 2 server" "a server lost for good ($m)"
            says "on all 2 replica" "a server lost for good ($m)"
            says "verify_rollups.sh .* --dropped-replica ch-2 --from '2026-12-16 11:00' --to '2026-12-16 12:00'" "a server lost for good ($m)"
            refuse 0 "--check, a server lost for good ($m)" X=1 $L --check; says "passed on 2 replica" "--check, lost ($m)"
            lost "HOST is not listed" "HOSTS=ch-1\nch-20\n" "ch-2 is not in system.clusters, which lists: ch-1 ch-20\."
            lost "HOST answers" "UP=ch-1\tch-1\t01\t7\t1\nch-2\tch-2\t01\t7\t1\nch-20\tch-20\t02\t7\t0\n" "ch-2 answers: it is not lost"
            lost "another server is silent" "UP=ch-1\tch-1\t01\t7\t1\n" "ch-20 does not answer either"
            lost "names differ" "UP=ch-1\tother\t01\t7\t1\nch-20\tch-20\t02\t7\t0\n" "name servers differently: ch-1 is other"
            lost "no own entry" "UP=ch-1\t\t01\t7\t1\nch-20\tch-20\t02\t7\t0\n" "name servers differently: ch-1 is nobody in"
            lost "a table is missing" "UP=ch-1\tch-1\t01\t6\t1\nch-20\tch-20\t02\t7\t0\n" "seven replicated tables: ch-1 has 6"
            lost "no survivor in the shard" "UP=ch-1\tch-1\t01\t7\t0\nch-20\tch-20\t02\t7\t0\n" "no other server of the shard of ch-2"
            lost "the servers cannot be asked" "DOWN=SELECT rep, me" "cannot ask the servers"
            lost "Keeper does not answer" "DOWN=SELECT t.table" "cannot read from Keeper"
            lost "Keeper lists nobody for a table" "KEEPER=3s/\t1\t/\t0\t/" "cannot read from Keeper"
            lost "a table is not in Keeper" "KEEPER=3d" "cannot read from Keeper"
            for i in 1 3 5 7 9 11; do lost "still in Keeper, line $i" "KEEPER=${i}s/\$/ch-2/" "on ch-1: SYSTEM DROP REPLICA 'ch-2' FROM TABLE sanzu.flows_"; done
            lost "sink_generation still in Keeper" "KEEPER=13s/\$/01-ch-2/" "on ch-1: SYSTEM DROP REPLICA '01-ch-2' FROM TABLE sanzu.sink_generation"
            lost "an unknown replica in Keeper" "KEEPER=1s/\$/ch-200/" "unknown replica ch-200 of sanzu.flows_1h_local"
            [ "$(grep -c 'SYSTEM DROP' "$tmp/err")" = 0 ] || fail "a command for an unknown replica is printed"
            # ch-2 is back with an empty disk: refused, with the same commands for the tables it lacks
            back() { UP="ch-1\tch-1\t01\t7\t1\nch-2\tch-2\t01\t$1\t1\nch-20\tch-20\t02\t7\t0\n" BACK=$2; export UP BACK; }
            drops() { [ "$(grep -c '^  on ch-1: SYSTEM DROP REPLICA' "$tmp/err")" = "$1" ] && [ "$(grep -c 'SYSTEM DROP' "$tmp/err")" = "$1" ] || fail "$2 ($m): not $1 commands: $(cat "$tmp/err")"; }
            six="flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local"
            K="1s/\$/ch-2/;3s/\$/ch-2/;5s/\$/ch-2/;7s/\$/ch-2/;9s/\$/ch-2/;11s/\$/ch-2/;13s/\$/01-ch-2/"
            back 0 "$six sink_generation\t0\n"
            lost "back, empty" "KEEPER=$K" "ch-2 answers, but lacks these tables: flows_local"; drops 7 "back, empty"
            says "'01-ch-2' FROM TABLE sanzu.sink_generation" "back, empty"; says "rebuild_tables.sh with --server ch-2, then clickhouse/raise_generation.sh WITHOUT" "back, empty"
            lost "back, empty, dropped" X=1 "Keeper no longer lists it for them. Run clickhouse/rebuild_tables.sh"; drops 0 "back, empty, dropped"
            back 1 "$six\t0\n"; lost "back, one table is there" "KEEPER=${K%;*}" "lacks these tables"; drops 6 "back, one table is there"
            back 6 "flows_local\t5\n"; lost "back, with rows" "KEEPER=1s/\$/ch-2/" "has 5 rows.*no command is printed"; drops 0 "back, with rows"
            back 0 ""; lost "back, its tables cannot be read" "KEEPER=$K" "but not which tables and rows"; drops 0 "back, its tables cannot be read"
            back 7 ""; lost "back, all tables" "KEEPER=$K" "it is not lost. Run without"; drops 0 "back, all tables"
            unset UP BACK
            for a in "--reason r" --check; do   # a server that is left must be writable too
                refuse 5 "a server lost, another read-only ($m $a)" "RO=flows_local" $L $a; says "^  ch-20: flows_local\$" "a server lost, another read-only ($m $a)"
                refuse 5 "silent: the read-only tables ($m $a)" "LESS=AS ro))" $L $a
            done
            # a second server falls silent after the conditions were checked
            refuse 5 "silent: the table's state ($m)" "STATE=1\t1\t0" $L --reason r
            for q in nowInBlock64 system.processes 'greatest(toUInt64'; do refuse 5 "silent: $q ($m)" "LESS=$q" $L --reason r; done
            LESS="GROUP BY u"; export LESS; raise_lost "silent: raw ($m)"; unset LESS; says "WARN: cannot read the highest" "silent: raw ($m)"
            refuse 5 "--check, silent: raw ($m)" "LESS=GROUP BY u" $L --check
            refuse 5 "--check, silent: the generations ($m)" "HELD=ch-1\t1\tx\n" $L --check
            SHOWN=1; export SHOWN; run 6 "silent after the raise ($m)" $L --reason r; unset SHOWN
            refuse 2 "the flag twice ($m)" X=1 $L --dropped-replica ch-3 --reason r
            refuse 2 "SQL in the name ($m)" X=1 $m --dropped-replica "a'b" --reason r
        done
        unset LOSTMODE
        refuse 5 "no flag, a server is down" DOWN=system.replicas $D --reason r; says "dropped-replica HOST.*lost for good" "no flag, a server is down"
        refuse 5 "no flag, a server lacks the table" "STATE=1\t1\t0" $D --reason r; says "back with an empty disk.*dropped-replica HOST" "no flag, a server lacks the table"
        refuse 5 "no flag, --check" "HELD=ch-1\t1\tx\nch-20\t1\tx\n" $D --check; says "dropped-replica HOST.*lost for good" "no flag, --check"
        unset HOSTS
        # the lost server is the one the script would ask
        refuse 5 "clickhouse-01 is lost" X=1 $D --dropped-replica clickhouse-01 --reason r
        grep -q 'service=clickhouse-02' "$LOG" && ! grep -q 'service=clickhouse-01' "$LOG" || fail "clickhouse-01 is lost: not another server asked"
        refuse 5 "the first pod is lost" X=1 $H --dropped-replica chi-rel-0-0 --reason r
        grep -q 'exec -i chi-rel-0-1-0 ' "$LOG" && ! grep -q 'exec -i chi-rel-0-0-0 ' "$LOG" || fail "the first pod is lost: not another pod asked"
        refuse 3 "connect up, a server lost" "CONNECT=right-connect-1\n" $D --dropped-replica ch-2 --reason r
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

# The last server of the cluster is lost with its disk. Uses what live() has set.
lose_a_server() {
    LOST=clickhouse-0$N
    q "SYSTEM FLUSH LOGS" >/dev/null
    tables=$(chx "$LOST" -q "SELECT count() FROM system.tables WHERE database = 'sanzu'")
    for _v in data cold; do docker volume inspect "${PROJECT}_$LOST-$_v" >/dev/null || fail "no volume ${PROJECT}_$LOST-$_v"; done
    compose rm -sf "$LOST" >/dev/null 2>&1
    docker volume rm "${PROJECT}_$LOST-data" "${PROJECT}_$LOST-cold" >/dev/null || fail "the volumes of $LOST are still there"
    # shellcheck disable=SC2086
    {
        run 5 "$LOST is lost, no flag" $R --reason test
        grep -q "dropped-replica HOST" "$tmp/err" || fail "$LOST is lost: the refusal does not name the flag: $(cat "$tmp/err")"
        run 5 "$LOST is lost, not dropped yet" $R --reason test --dropped-replica "$LOST"
        sed -n 's/^  on \([^ ]*\): \(SYSTEM DROP REPLICA .*\)/\1 \2/p' "$tmp/err" >"$tmp/drop"
        [ "$(wc -l <"$tmp/drop")" = 7 ] || fail "$LOST is lost: not seven commands: $(cat "$tmp/err")"
        while read -r _h _sql; do
            _i=0   # Keeper calls the server active until its session has ended
            until chx "$_h" -q "$_sql" 2>"$tmp/ins"; do
                _i=$((_i + 1)); [ $_i -lt 60 ] || fail "$_h: $_sql: $(cat "$tmp/ins")"; sleep 1
            done
        done <"$tmp/drop"
        run 5 "dropped, no flag" $R --reason test
        run 5 "a server that answers" $R --reason test --dropped-replica clickhouse-01
        run 0 "--check without $LOST" $R --check --dropped-replica "$LOST"
        run 0 "raise without $LOST" $R --reason "disk lost" --wait-minutes 0 --dropped-replica "$LOST"
        g2=$out
        got=$(q "SELECT count(), countIf(g = $g2) FROM clusterAllReplicas('{cluster}', view(SELECT max(gen) AS g FROM sanzu.sink_generation)) SETTINGS skip_unavailable_shards = 1 FORMAT TSV" | tr '\t' ' ')
        [ "$got" = "$((N - 1)) $((N - 1))" ] || fail "after the raise without $LOST (replicas, showing $g2): '$got', want $((N - 1)) of both"
        got=$(q "SELECT reason FROM sanzu.sink_generation WHERE gen = $g2")
        [ "$got" = "disk lost (without $LOST)" ] || fail "the reason of the raise without $LOST: '$got'"
    }
    _from=$(echo "$planted" | cut -c1-16); _to=$(q "SELECT formatDateTime(toDateTime('$planted') + 3600, '%Y-%m-%d %H:00')")
    "$ROOT/clickhouse/verify_rollups.sh" --docker --project "$PROJECT" --from "$_from" --to "$_to" --dropped-replica "$LOST" 2>"$tmp/err" ||
        fail "verify_rollups.sh without $LOST: status $?: $(cat "$tmp/err")"
    grep -q "Left out: $LOST" "$tmp/err" || fail "verify_rollups.sh does not say that $LOST was left out: $(cat "$tmp/err")"

    # rebuild: the same name, an empty disk, the tables of a server of its shard (views last)
    compose up -d --no-deps "$LOST" >/dev/null 2>&1
    _i=0; until chx "$LOST" -q "SELECT 1" >/dev/null 2>&1; do _i=$((_i + 1)); [ $_i -lt 90 ] || fail "$LOST does not start"; sleep 1; done
    # shellcheck disable=SC2086
    run 5 "$LOST without tables" $R --check
    # shellcheck disable=SC2086
    run 5 "$LOST without tables, with the flag" $R --check --dropped-replica "$LOST"
    grep -q "$LOST answers, but lacks these tables: .*Keeper no longer lists it" "$tmp/err" || fail "$LOST without tables: $(cat "$tmp/err")"
    # the operator's script, which also removes the old replica of the eighth replicated table, migrate.sh's own
    "$ROOT/clickhouse/rebuild_tables.sh" --docker --project "$PROJECT" --server "$LOST" 2>"$tmp/ins" ||
        fail "rebuild_tables.sh: status $?: $(cat "$tmp/ins")"
    got=$(chx "$LOST" -q "SELECT count() FROM system.tables WHERE database = 'sanzu'")
    [ "$got" = "$tables" ] || fail "$LOST has $got tables after the rebuild, had $tables: $(cat "$tmp/ins")"
    wait_up
    _i=0
    # shellcheck disable=SC2086
    until "$RAISE" $R --check >/dev/null 2>"$tmp/err"; do _i=$((_i + 1)); [ $_i -lt 30 ] || fail "--check after the rebuild of $LOST: $(cat "$tmp/err")"; sleep 2; done
    [ "$(shows)" = "$N" ] || fail "--check after the rebuild does not show all $N replicas: $(cat "$tmp/err")"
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
          [ \"\${LOST:-}\" = '' ] || compose up -d --no-deps \"\$LOST\" >/dev/null 2>&1 || true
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
        planted=$(q "SELECT toStartOfHour(now() - 30 * 3600)")
        q "INSERT INTO sanzu.flows_local (time_received, exporter_address, kafka_partition, kafka_offset, sanzu_unit)
           SELECT toDateTime('$planted') + 60, toIPv6('$EXP'), 7774, 1, bitShiftLeft(toUInt64($lost), 32) + 1"
        run 5 "--check, raw is ahead of the table" $R --check
        grep -q "units of generation $lost" "$tmp/err" || fail "--check does not name the lost generation $lost: $(cat "$tmp/err")"
        done=0
        run 0 "raise above the lost generation" $R --reason "repair of a lost raise" --wait-minutes 0
        [ "$out" -gt "$lost" ] || fail "the repair raised to $out, not above the lost generation $lost"
        done=1
        run 0 "--check after the repair" $R --check
        [ "${DESTROY_REPLICA:-0}" = 1 ] || { echo "sink_generation: the step with a lost server was not run (DESTROY_REPLICA=1)" >&2; return 0; }
        lose_a_server
    }
}

case ${1:-} in
    static) static ;;
    live) live ;;
    *) echo "usage: tests/sink_generation.sh static|live" >&2; exit 2 ;;
esac
