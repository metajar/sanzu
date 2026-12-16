#!/bin/sh
# clickhouse/replay_offsets.sh. Quiet on success; non-zero with a reason on failure.
#   static  (make test) no stack. docker and kubectl are doubles; what the script runs in the Kafka container really
#           runs here, against doubles of the two Kafka tools that keep records, offsets and a group in files. Their
#           output and statuses follow Kafka's source (GetOffsetShell, ConsumerGroupCommand, 4.3): a time without a
#           later record gives no line; errors go to stdout with status 0; a reset outside the log is clamped.
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPLAY="$ROOT/clickhouse/replay_offsets.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' INT TERM
fail() { echo "replay_offsets: FAIL: $*" >&2; exit 1; }

static() {
    mkdir "$tmp/bin" "$tmp/kbin"
    cat >"$tmp/bin/docker" <<'SH2'
#!/bin/sh
echo "$(basename "$0") $*" >>"$LOG"
case "$*" in
  *"exec -i "*"sh -s")   # the Kafka container or broker pod
    case "$*" in *k4fka*) ;; *) echo "not the Kafka container: $*" >&2; exit 1 ;; esac
    [ -z "${KDOWN:-}" ] || exit 1
    sed "s#/opt/kafka/bin/#$KBIN/#" | TMPDIR=$K sh -s ;;
  *exec*)
    sql=$(cat)
    case $0 in */kubectl) [ "$(echo "$sql" | head -n 1)" = s3cret ] || exit 1; sql=$(echo "$sql" | tail -n +2) ;; esac
    echo "SQL $sql" >>"$LOG"
    [ -z "${DOWN:-}" ] || exit 210
    case $sql in
      # now is 13:00; per server: name, how many must answer, the default of the setting, the engine of flows_local
      *toIntervalSecond*) date -u -d "@$((1800018000 + $(echo "$sql" | sed -n 's/.*toIntervalSecond(\([0-9]*\)).*/\1/p')))" '+%Y-%m-%d %H:%M:%S' ;;
      *engine_full*) [ "${WINDOWS-x}" != fail ] || exit 1
          case $sql in *"rep != 'ch-9'"*"skip_unavailable_shards = 1"*|*"rep != ''"*"skip_unavailable_shards = 0"*) ;; *) echo "the servers: $sql" >&2; exit 1 ;; esac
          w() { printf 'ch-%s\t2\t%s\tReplicatedMergeTree(...) ORDER BY x SETTINGS index_granularity = 8192, replicated_deduplication_window = 250000%s\n' "$1" "$2" "${3:+, replicated_deduplication_window_seconds = $3}"; }
          set -f; for x in ${WINDOWS-1:3600:3600 2:3600:3600}; do IFS=:; set -- $x; unset IFS; w "$1" "$2" "${3:-}"; done ;;
      # the hours given are 1800000000 and +1 h; now is +5 h
      *timezone*) printf '%s\t%s\t%s\t1\t%s\t%s\tUTC\n' "${FIRST:-1800000000}" "${SAME:-1}" "${END:-1800003600}" "${NOW:-1800018000}" "${OPEN:-1800018000}" ;;
      *) echo "unexpected SQL: $sql" >&2; exit 1 ;;
    esac ;;
  ps*service=clickhouse-0[12]*) case "$*" in *project=right*) echo c0ffee ;; esac ;;
  ps*service=kafka*) echo "${KAFKA-k4fka}" ;;
  ps*service=connect*) printf '%b' "${CONNECT:-}" ;;
  # as Docker lists it: the stack's own Connect is on the network too, with Compose's labels
  ps*network=right_default*) printf 'right-kafka-1 apache/kafka:4 1/False\n%b' "${NETWORK:-}"
      [ -z "${CONNECT:-}" ] || printf 'right-connect-1 sanzu-connect:0.2.0 1/False\n' ;;
  *"get kafkatopics.kafka.strimzi.io flows-raw "*) [ -z "${NORET:-}" ] || exit 1; printf '{"min.insync.replicas":2,"retention.ms":%s%s}' "${RETMS:-172800000}" "${RETBYTES:+,\"retention.bytes\":$RETBYTES}" ;;
  *"get kafkas.kafka.strimzi.io kc "*) printf '{"num.partitions":1}' ;;
  *spec.replicas*) printf %s "${REPLICAS:-0}" ;;
  *containers*env*) printf 'KAFKA_BROKERS=%s\nKAFKA_SASL_USER=rel-connect-user\nKAFKA_TOPIC_RAW=flows-raw\nKAFKA_CONSUMER_GROUP=sanzu-connect\n' "${BROKERS-kc-kafka-bootstrap.ns.svc:9093}" ;;
  *"get deployment"*) echo deployment.apps/rel-connect ;;
  *component=connect*) printf '%b' "${CONNECT:-}" ;;
  *component=dlq-replay*) printf '%b' "${NETWORK:-}" ;;
  *strimzi.io/cluster=kc,*) printf 'k4fka-0 k4fka-1' ;;
  *altinity.com/chi=rel\ *) printf 'chi-rel-0-0-0 chi-rel-0-1-0' ;;
  *"get secret rel-clickhouse-users"*) printf s3cret | base64 ;;
  *"get secret rel-connect-user"*) printf k4fkapw | base64 ;;
  *"get secret kc-cluster-ca-cert"*) printf 'CA-LINE' | base64 ;;
  *) echo "unexpected call: $*" >&2; exit 1 ;;
esac
SH2
    cp "$tmp/bin/docker" "$tmp/bin/kubectl"
    # in $K, rec.P: "offset time_ms" per record; end.P: the end of the log; com: "partition offset"
    cat >"$tmp/kbin/kafka-get-offsets.sh" <<'SH2'
#!/bin/sh
echo "get-offsets $*" >>"$LOG"
if [ -n "${SASL:-}" ]; then
    for a in "$@"; do case $a in *client.properties) c=$a ;; esac; done
    grep -q k4fkapw "$c" && grep -q CA-LINE "$(sed -n 's/^ssl.truststore.location=//p' "$c")" || exit 1
fi
[ -z "${GETFAIL:-}" ] || { echo "Error occurred: timeout" >&2; exit 1; }
while [ "$1" != --time ]; do shift; done; time=$2
for f in $(ls "$K" | sed -n 's/^end\.//p' | sort -n); do
    [ "${SKIP:-}" != "$f" ] || { echo "Skip getting offsets for topic-partition flows-raw-$f due to error: no leader" >&2; continue; }
    [ "${MISSING:-}" != "$f" ] || continue
    case $time in
      -1) o=$(cat "$K/end.$f") ;;
      -2) o=$(head -n 1 "$K/rec.$f" | cut -d' ' -f1); o=${o:-$(cat "$K/end.$f")} ;;
      *) o=$(awk -v t="$time" '$2 >= t {print $1; exit}' "$K/rec.$f") ;;
    esac
    [ -z "$o" ] || echo "flows-raw:$f:$o"
done
SH2
    cat >"$tmp/kbin/kafka-consumer-groups.sh" <<'SH2'
#!/bin/sh
echo "consumer-groups $*" >>"$LOG"
err() { printf '\nError: %s\n' "$*"; exit 0; }
[ -z "${GROUPFAIL:-}" ] || err "Executing consumer group command failed due to GROUP_AUTHORIZATION_FAILED"
[ -z "${NOGROUP:-}" ] || err "Consumer group 'sanzu-connect' does not exist."
case "$*" in
  *--state*) printf '\nGROUP           COORDINATOR (ID)          ASSIGNMENT-STRATEGY  STATE                #MEMBERS\nsanzu-connect   kafka:9092  (1)           %s                    %s                %s\n' "-" "${STATE:-Empty}" "${MEMBERS:-0}" ;;
  *--reset-offsets*)
     [ "${MEMBERS:-0}" = 0 ] || err "Assignments can only be reset if the group 'sanzu-connect' is inactive"
     while [ "$1" != --from-file ]; do shift; done
     [ -z "${LOSTRESET:-}" ] || exit 0
     while IFS=, read -r _t p o; do
         s=$(head -n 1 "$K/rec.$p" | cut -d' ' -f1); e=$(cat "$K/end.$p"); s=${s:-$e}
         [ "$o" -ge "$s" ] || o=$s; [ "$o" -le "$e" ] || o=$e
         sed -i "/^$p /d" "$K/com"; echo "$p $o" >>"$K/com"
     done <"$2" ;;
  *--offsets*) printf "\nConsumer group 'sanzu-connect' has no active members.\n" >&2
     printf '\nGROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID\n'
     while read -r p o; do echo "sanzu-connect   flows-raw       $p          $o   $(cat "$K/end.$p")     9   -  -  -"; done <"$K/com"
     echo "sanzu-connect   other-topic       0          5   9     4   -  -  -" ;;
esac
SH2
    cat >"$tmp/kbin/kafka-configs.sh" <<'SH2'
#!/bin/sh
[ -z "${NORET:-}" ] || { echo "Error while executing config command"; exit 1; }
echo "All configs for topic flows-raw are:"
echo "  retention.bytes=${RETBYTES:--1} sensitive=false synonyms={DEFAULT_CONFIG:log.retention.bytes=-1}"
echo "  retention.ms=${RETMS:-172800000} sensitive=false synonyms={DYNAMIC_TOPIC_CONFIG:retention.ms=172800000}"
SH2
    chmod +x "$tmp/bin/docker" "$tmp/bin/kubectl" "$tmp/kbin/"*
    unset COMPOSE_PROJECT_NAME DOWN KDOWN FIRST SAME END NOW OPEN KAFKA CONNECT NETWORK REPLICAS BROKERS SASL GETFAIL SKIP MISSING GROUPFAIL NOGROUP STATE MEMBERS LOSTRESET NORET RETMS RETBYTES 2>/dev/null || true
    PATH="$tmp/bin:$PATH" LOG="$tmp/log" K="" KBIN="$tmp/kbin"; export PATH LOG K KBIN
    tab=$(printf '\t') nk=0
    H=1800000000 F="2027-01-15 08:00" T="2027-01-15 09:00"   # the hour, as the double of ClickHouse has it
    fresh() { nk=$((nk + 1)); K="$tmp/k$nk"; mkdir "$K"; : >"$K/com"; }   # a new Kafka
    # part P COMMITTED|- END OFFSET:SECONDS_FROM_THE_HOUR...
    part() {
        _p=$1; [ "$2" = - ] || echo "$_p $2" >>"$K/com"; echo "$3" >"$K/end.$_p"; shift 3; : >"$K/rec.$_p"
        for _r in "$@"; do echo "${_r%%:*} $(((H + ${_r#*:}) * 1000))" >>"$K/rec.$_p"; done
    }
    commit() { sed -i "/^$1 /d" "$K/com"; [ "$2" = - ] || echo "$1 $2" >>"$K/com"; }
    run() { # run WANT_STATUS WHAT VAR=VALUE args...: stdout in $out, stderr in $tmp/err
        _want=$1; _what=$2; _v=$3; shift 3; : >"$LOG"; cp "$K/com" "$tmp/before"; _rc=0
        # shellcheck disable=SC2163  # NAME=VALUE
        export "$_v"; case $_v in NOW=*\ RETMS=*) NOW=${_v%% *}; NOW=${NOW#NOW=} RETMS=${_v##*=}; export NOW RETMS ;; esac
        out=$("$REPLAY" "$@" 2>"$tmp/err") || _rc=$?; unset "${_v%%=*}"; case $_v in NOW=*) unset RETMS ;; esac
        [ "$_rc" = "$_want" ] || fail "$_what: exit status $_rc, want $_want: $(cat "$tmp/err") $out"
        ! grep -q -- '--to-datetime' "$LOG" || fail "$_what: --to-datetime"
        case " $* " in *" --apply "*) ;; *) ! grep -q reset-offsets "$LOG" || fail "$_what: a reset without --apply" ;; esac
        case $_want in [1-5]) cmp -s "$K/com" "$tmp/before" || fail "$_what: refused, but the offsets changed" ;; esac
    }
    says() { tr '\n' ' ' <"$tmp/err" | grep -q -- "$1" || fail "$_what: the message lacks '$1': $(cat "$tmp/err")"; }
    row() { printf '%s\n' "$out" | grep -qx "$(echo "$1" | tr ' ' "$tab")" || fail "$_what: no line '$1' in: $out"; }
    com() { [ "$(sort -n "$K/com" | tr '\n' ';')" = "$1" ] || fail "$_what: committed offsets '$(sort -n "$K/com" | tr '\n' ';')', want '$1'"; }

    # 0 read up to the end; 1 lags behind the hour; 2 nothing committed; 3 never had a record; 4 no record since the
    # hour; 5 a record of the hour with a Kafka time 5 minutes before it (a clock set back); 6 one of 11 minutes
    # before; 7 offsets above 2^31, and the old part of the log deleted
    world() {
        fresh
        part 0 50 50 0:-9000 20:-700 30:10 40:4000
        part 1 5 50 0:-90000 10:-9000 30:10 40:4000
        part 2 - 50 10:-9000 30:10
        part 3 - 0
        part 4 9 9 0:-9000 8:-700
        part 5 50 50 0:-9000 25:-300 30:10
        part 6 50 50 0:-9000 25:-660 30:10
        part 7 5000000050 5000000060 5000000000:-9000 5000000030:10
    }
    # shellcheck disable=SC2086  # $m is a list of words
    for m in "--docker --project right" "--helm --namespace ns --release rel"; do
        case $m in --helm*) SASL=1; export SASL ;; esac
        world
        run 0 "plan ($m)" X=1 $m --from "$F"
        row "partition committed log_start log_end target read_again"
        row "0 50 0 50 30 20"; row "1 5 0 50 5 0"; row "2 - 10 50 10 -"; row "3 - 0 0 - -"; row "4 9 0 9 9 0"
        row "5 50 0 50 25 25"; row "6 50 0 50 30 20"
        row "7 5000000050 5000000000 5000000060 5000000030 20"
        says "PLAN for $F (UTC).*85 records are read again.*--apply"; cmp -s "$K/com" "$tmp/before" || fail "$_what: the offsets changed"
        ! grep -q 's3cret\|k4fkapw\|CA-LINE' "$LOG" || fail "$_what: a secret is on a command line"
        ! ls "$K" | grep -qv '^com$\|^rec\.\|^end\.' || fail "$_what: left over in the Kafka container: $(ls "$K")"
        run 0 "apply ($m)" X=1 $m --from "$F" --apply
        says "SET and read back"; com "0 30;1 5;2 10;4 9;5 25;6 30;7 5000000030;"
        run 0 "apply again ($m)" X=1 $m --from "$F" --apply; com "0 30;1 5;2 10;4 9;5 25;6 30;7 5000000030;"
        world; run 0 "no margin ($m)" X=1 $m --from "$F" --margin-minutes 0; row "5 50 0 50 30 20"
        run 0 "wider margin ($m)" X=1 $m --from "$F" --margin-minutes 11; row "6 50 0 50 25 25"

        world
        run 3 "Connect runs ($m)" "CONNECT=rel-connect-1\n" $m --from "$F"
        run 3 "DLQ replay runs ($m)" "NETWORK=lazy_wu sanzu-connect:0.2.0\n" $m --from "$F"
        run 3 "a member is left ($m)" MEMBERS=2 $m --from "$F" --apply; says "still has 2 member"
        run 5 "no such group ($m)" NOGROUP=1 $m --from "$F"; says "does not exist"
        run 5 "the group cannot be read ($m)" GROUPFAIL=1 $m --from "$F"; says GROUP_AUTHORIZATION_FAILED
        run 5 "no leader ($m)" SKIP=4 $m --from "$F" --apply; says "flows-raw-4"
        run 5 "a partition is not listed ($m)" MISSING=4 $m --from "$F"; says "partition 4 cannot be read"
        run 5 "the tool fails ($m)" GETFAIL=1 $m --from "$F"; says "timeout"
        run 5 "no exec ($m)" KDOWN=1 $m --from "$F"
        run 5 "ClickHouse does not answer ($m)" DOWN=1 $m --from "$F"
        run 6 "the reset has no effect ($m)" LOSTRESET=1 $m --from "$F" --apply; says "0 (want 30, is 50).*Do NOT start Connect"
        part 8 12 9 0:-9000; run 5 "committed beyond the end ($m)" X=1 $m --from "$F"; says "8 (12, end 9)"

        # retention: what was never read is gone; the oldest record left is already of the hour; everything is gone
        for w in "never read|5 50 10:-9000 30:10|10" "the oldest is of the hour|50 50 30:10|30" "emptied|50 50|50"; do
            world; _n=${w%%|*}; _a=${w#*|}; part 8 ${_a%|*}
            # now is 5 h after the hour: a retention of 5 h may have deleted records of it, so may a limit in bytes
            for v in RETMS=18000000 RETBYTES=1000000 NORET=1; do
                run 4 "retention, $_n, $v ($m)" $v $m --from "$F" --apply; says "partition 8: "; says "--accept-deleted"
            done
            run 0 "accepted, $_n ($m)" NORET=1 $m --from "$F" --apply --accept-deleted; says "WARN"
            grep -qx "8 ${w##*|}" "$K/com" || fail "$_what: partition 8 is at $(grep '^8 ' "$K/com"), want ${w##*|}"
        done
        # never read and deleted is a loss at any age; a quiet partition is none while the hour is younger than 48 h
        world; part 8 5 50 10:-9000 30:10; run 4 "never read, 48 h kept ($m)" X=1 $m --from "$F"
        for w in "50 50 30:10|30" "50 50|50"; do for v in X=1 RETMS=-1 RETMS=999999999999; do
            world; part 8 ${w%|*}; run 0 "quiet partition, $v ($m)" $v $m --from "$F" --apply
            grep -qx "8 ${w#*|}" "$K/com" || fail "$_what: partition 8 is at $(grep '^8 ' "$K/com")"
        done; done
        run 4 "longer than 48 h ago, retention raised ($m)" "NOW=1800172800 RETMS=345600000" $m --from "$F"
        world; part 8 0 0; run 0 "empty, offset 0 committed ($m)" X=1 $m --from "$F" --apply; row "8 0 0 0 0 0"

        # --caught-up: the hour from H to H + 3600, and 30 minutes. 0 past; 1 never had a record; 2 one needed record
        C="$m --caught-up"
        fresh; part 0 50 50 0:-9000 30:10; part 1 - 0; part 2 41 50 0:-9000 30:3500 40:5399 41:5400
        run 0 "past ($m)" "CONNECT=rel-connect-1\n" $C --from "$F" --to "$T"
        row "partition committed needed past"; row "0 50 50 yes"; row "1 - 0 yes"; row "2 41 41 yes"
        says "allowed from 2027-01-15 14:00:00 (UTC), 60 minutes from now, if"
        # the deduplication window: SERVER:DEFAULT[:SET IN THE TABLE]
        window() { run 0 "window $1 ($m)" "WINDOWS=$1" $C --from "$F" --to "$T"; says "allowed from 2027-01-15 $2 (UTC), $3, if"; }
        window "1:3600:600 2:3600:600" 14:00:00 "60 minutes from now"
        window "1:3600:7200 2:3600:7200" 15:00:00 "2 h from now, the deduplication window of flows_local"
        window "1:3600 2:3600" 14:00:00 "60 minutes from now"
        window "1:10800 2:10800" 16:00:00 "3 h from now, the deduplication window of flows_local"
        window "1:10800:3600 2:10800:3600" 14:00:00 "60 minutes from now"
        window "1:3600:3600 2:3600:7200" 15:00:00 "2 h from now, the deduplication window of flows_local"
        window "1:3600:5430 2:3600" 14:30:30 "91 minutes from now, the deduplication window of flows_local"
        for w in fail "" "1:3600:3600" "1:3600:3600 2:" "1:3600:3600 2:x"; do
            run 5 "window not readable: $w ($m)" "WINDOWS=$w" $C --from "$F" --to "$T"
            says "deduplication window of sanzu.flows_local.*cannot be read on every server"
            ! grep -q "allowed from" "$tmp/err" || fail "$_what: a time is printed"
        done
        run 0 "past, a server is lost ($m)" X=1 $C --from "$F" --to "$T" --dropped-replica ch-9
        run 1 "one record short ($m)" X=1 $C --from "$F" --to "$T" --margin-minutes 31; row "2 41 50 no"; says "NOT YET.*partition: 2"
        commit 2 40; run 1 "one offset short ($m)" MEMBERS=2 $C --from "$F" --to "$T"; row "2 40 41 no"
        commit 2 -; run 1 "nothing committed ($m)" X=1 $C --from "$F" --to "$T"; row "2 - 41 no"
        commit 2 50; run 0 "past again ($m)" MEMBERS=2 $C --from "$F" --to "$T"
        run 1 "DLQ replay ($m)" "NETWORK=lazy_wu sanzu-connect:0.2.0\n" $C --from "$F" --to "$T"; says "DLQ replay"
        run 1 "ended a moment ago ($m)" NOW=1800005399 $C --from "$F" --to "$T"; says "less than 30 minutes"
        run 1 "open hour ($m)" OPEN=1800000000 $C --from "$F" --to "$T"; says "has not ended"
        run 5 "--caught-up, no leader ($m)" SKIP=2 $C --from "$F" --to "$T"
        run 2 "empty range ($m)" END=1800000000 $C --from "$F" --to "$F"
        run 2 "--caught-up --apply ($m)" X=1 $C --from "$F" --to "$T" --apply
        run 2 "--caught-up without --to ($m)" X=1 $C --from "$F"
    done
    unset SASL
    world; D="--docker --project right"
    # shellcheck disable=SC2086
    {
        for f in "2027-01-15 08:30" "2027-01-15" "2027-01-15 08:00:00" "2027-01-15 08:00' OR 1" "yesterday"; do
            run 2 "not a whole hour: $f" X=1 $D --from "$f" --apply; says "whole hour"
        done
        run 2 "no --from" X=1 $D
        run 2 "no such hour" SAME=0 $D --from "2027-02-31 08:00"
        run 2 "in the future" NOW=1799999999 $D --from "$F"
        run 2 "--to with a plan" X=1 $D --from "$F" --to "$T"
        run 2 "bad margin" X=1 $D --from "$F" --margin-minutes 1441
        run 2 "shell in the group" X=1 $D --from "$F" --group 'a;b'
        run 2 "no mode" X=1 --from "$F"
        run 2 "both modes" X=1 --docker --helm --from "$F"
        run 5 "wrong project" X=1 --docker --project wrong --from "$F"
        run 5 "no Kafka" KAFKA= $D --from "$F"
        run 0 "a server is lost" X=1 $D --from "$F" --dropped-replica clickhouse-01
        grep -q 'service=clickhouse-02' "$LOG" && ! grep -q 'service=clickhouse-01' "$LOG" || fail "the lost server was asked"
        H2="--helm --namespace ns --release rel"
        run 3 "replicas 2" REPLICAS=2 $H2 --from "$F"
        run 5 "Kafka is somewhere else" BROKERS=kafka:9092 $H2 --from "$F"
    }
    "$REPLAY" --help | grep -q 'do NOT start Connect' || fail "--help does not give the exit statuses"
}

case ${1:-} in
    static) static ;;
    *) echo "usage: tests/replay_offsets.sh static" >&2; exit 2 ;;
esac
