# shellcheck shell=sh disable=SC2154,SC2034  # variables of the caller
# Sourced by raise_generation.sh, verify_rollups.sh, replay_offsets.sh and rebuild_tables.sh (POSIX sh): how the operator
# scripts reach ClickHouse and Kafka in the Docker stack or a Helm release. Not a command.
#
# The caller sets: mode (docker|helm), project, ns, release, chi, secret, lost, nothing, ROOT, ENV_FILE, and
# defines say and die STATUS MESSAGE... . open_clickhouse then sets: server (container or pod); for Helm also sel, dep (the
# Connect Deployment) and fullname; and defines ch SQL [client args...], which runs SQL as the admin user, and
# on HOST SQL, the same on the server that system.clusters lists as HOST.
# Exit statuses used here: 2 usage or a missing tool, 3 something still writes (connect_at_zero), 5 no access.

is_number() { case $1 in ''|*[!0-9]*|??????*) return 1 ;; esac; }

check_target() { # the options that say where, before anything is contacted
    case $mode in docker|helm) ;; *) die 2 "give --docker or --helm (--help)" ;; esac
    if [ "$mode" = helm ]; then
        [ -n "$ns" ] && [ -n "$release" ] || die 2 "--helm needs --namespace and --release"
        command -v kubectl >/dev/null || die 2 "kubectl not found"
    else
        command -v docker >/dev/null || die 2 "docker not found"
        [ -n "$project" ] || project=${COMPOSE_PROJECT_NAME:-}
        [ -n "$project" ] || [ ! -f "$ENV_FILE" ] || project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$ENV_FILE" | tail -n 1)
        project=${project:-docker}
    fi
}

k() { kubectl -n "$ns" "$@"; }

open_clickhouse() {
    if [ "$mode" = docker ]; then
        # With a server lost for good: the first one that is another
        for _s in clickhouse-01 ${lost:+clickhouse-02 clickhouse-03 clickhouse-04}; do
            [ "$_s" != "$lost" ] || continue
            server=$(docker ps -q --filter "label=com.docker.compose.project=$project" \
                --filter "label=com.docker.compose.service=$_s") || die 5 "docker ps failed"
            server=$(echo "$server" | head -n 1)
            [ -z "$server" ] || break
        done
        # Also the proof that the project name is right: with a wrong one no Connect would be found either.
        [ -n "$server" ] || die 5 "no running clickhouse-01 in Compose project '$project' (--project). $LOST_HINT"
        # SQL on stdin, as the Docker stack's passwordless admin
        ch() { _sql=$1; shift; printf '%s\n' "$_sql" | docker exec -i "$server" clickhouse-client --user default "$@"; }
        on() ( # a subshell: $server is changed for this call only
            server=$(docker ps -q --filter "label=com.docker.compose.project=$project" --filter "label=com.docker.compose.service=$1" | head -n 1)
            [ -n "$server" ] || { echo "no running $1 in Compose project '$project'" >&2; exit 1; }
            ch "$2"
        )
        return
    fi
    sel="app.kubernetes.io/instance=$release,app.kubernetes.io/component"
    dep=$(k get deployment -l "$sel=connect" -o name) || die 5 "kubectl get deployment failed"
    [ "$(echo "$dep" | grep -c .)" = 1 ] || die 5 "expected one Connect Deployment of release '$release' in namespace '$ns', found: '$(echo $dep)'"
    fullname=${dep##*/}; fullname=${fullname%-connect}
    server=$(k get pods -l "clickhouse.altinity.com/chi=${chi:-$fullname}" --field-selector status.phase=Running \
        -o 'jsonpath={.items[*].metadata.name}') || die 5 "kubectl get pods failed"
    # a pod on a lost node stays Running for minutes: not the pod of $lost (its Service name plus -0)
    server=$(printf '%s\n' $server | grep -vx -e "$lost-[0-9]*" | head -n 1)
    [ -n "$server" ] || die 5 "no running pod of ClickHouseInstallation '${chi:-$fullname}' in namespace '$ns' (--chi)"
    secret=${secret:-$fullname-clickhouse-users}
    pw=$(k get secret "$secret" -o 'jsonpath={.data.admin-password}') || die 5 "cannot read Secret $secret (--secret)"
    pw=$(printf %s "$pw" | base64 -d) || die 5 "Secret $secret: admin-password is not base64"
    [ -n "$pw" ] || die 5 "Secret $secret has no admin-password (--secret)"
    # The password goes in on stdin, before the SQL: on a command line every process list would show it.
    ch() {
        _sql=$1; shift
        printf '%s\n%s\n' "$pw" "$_sql" | k exec -i "$server" -c clickhouse -- sh -c \
            'IFS= read -r CLICKHOUSE_PASSWORD; export CLICKHOUSE_PASSWORD; exec clickhouse-client --user sanzu_admin "$@"' sh "$@"
    }
    on() ( server=$1-0; ch "$2" )   # the pod of a host: its Service name plus -0
}

# ------------------------------------------------------------------ what writes as sanzu_ingest
# connect_up, dlq_up: $up = the running Connect / DLQ replay containers or pods, empty when none.
connect_up() {
    if [ "$mode" = docker ]; then
        # running, paused and restarting containers: docker ps without -a lists all three
        up=$(docker ps --format '{{.Names}}' --filter "label=com.docker.compose.project=$project" \
            --filter "label=com.docker.compose.service=connect") || die 5 "docker ps failed. $nothing"
    else
        pods_up connect
    fi
}
dlq_up() {
    if [ "$mode" = docker ]; then
        # make dlq-replay runs the Connect image outside Compose, on the stack's network. The stack's own Connect is
        # there too: only Compose sets container-number (and oneoff=True for a "compose run", which counts)
        up=$(docker ps --format '{{.Names}} {{.Image}} {{.Label "com.docker.compose.container-number"}}/{{.Label "com.docker.compose.oneoff"}}' \
            --filter "network=${project}_default") || die 5 "docker ps failed. $nothing"
        up=$(echo "$up" | awk '$2 ~ /sanzu-connect/ && $3 !~ /^[0-9]+\/False$/ {print $1}')
    else
        pods_up dlq-replay
    fi
}
pods_up() { # Terminating pods are listed too, and may still be inserting
    up=$(k get pods -l "$sel=$1" --field-selector 'status.phase!=Succeeded,status.phase!=Failed' -o name) || die 5 "kubectl get pods failed. $nothing"
}
connect_at_zero() { # exit 3 if anything that writes as sanzu_ingest is up
    if [ "$mode" = docker ]; then
        connect_up
        [ -z "$up" ] || die 3 "Connect is not stopped: $(echo $up). Run docker compose ... stop connect. $nothing"
        dlq_up
        [ -z "$up" ] || die 3 "a container with the Connect image runs on the stack's network (a DLQ replay?): $(echo $up). $nothing"
        return
    fi
    _n=$(k get "$dep" -o 'jsonpath={.spec.replicas}') || die 5 "kubectl get $dep failed. $nothing"
    [ "$_n" = 0 ] || die 3 "$dep has replicas: $_n. Run kubectl -n $ns scale $dep --replicas=0. $nothing"
    connect_up
    [ -z "$up" ] || die 3 "connect pods still exist: $(echo $up). Wait until they are gone. $nothing"
    dlq_up
    [ -z "$up" ] || die 3 "dlq-replay pods still exist: $(echo $up). Wait until they are gone. $nothing"
}

# ------------------------------------------------------------------ Kafka
# open_kafka (after open_clickhouse): sets kafka (container or broker pod) and, where the caller left them empty,
# topic and group; for Helm they come from the environment of the Connect Deployment.
# kafka_sh SCRIPT: runs SCRIPT in there with sh. In it, t TOOL.sh args... runs a Kafka tool against the broker, and $D is
# a directory that is removed at the end. The script goes in on stdin, and with Helm so does the password of Connect's
# Kafka user (its ACL is enough): on a command line every process list would show it.
# The tools end with status 0 on most errors and print "Error: ..." on stdout: the caller must look for what it expects.
open_kafka() {
    _pre='umask 077; D=$(mktemp -d) || exit 9; trap '"'rm -rf \"\$D\"'"' EXIT
unset KAFKA_OPTS KAFKA_JMX_OPTS JMX_PORT KAFKA_JVM_PERFORMANCE_OPTS KAFKA_LOG4J_OPTS
export LOG_DIR="$D/log"'
    if [ "$mode" = docker ]; then
        topic=${topic:-flows-raw} group=${group:-sanzu-connect}
        kafka=$(docker ps -q --filter "label=com.docker.compose.project=$project" \
            --filter "label=com.docker.compose.service=kafka") || die 5 "docker ps failed. $nothing"
        kafka=$(echo "$kafka" | head -n 1)
        [ -n "$kafka" ] || die 5 "no running kafka in Compose project '$project'. $nothing"
        _pre="$_pre
export KAFKA_HEAP_OPTS=-Xmx64m
t() { _x=\$1; shift; /opt/kafka/bin/\$_x --bootstrap-server kafka:9092 \"\$@\" </dev/null; }"
        kafka_sh() { printf '%s\n%s\n' "$_pre" "$1" | docker exec -i "$kafka" sh -s; }
        # retention: $ret_ms and $ret_bytes of the topic; empty when they cannot be read
        retention() {
            _r=$(kafka_sh "t kafka-configs.sh --describe --all --entity-type topics --entity-name $topic 2>&1") || _r=""
            ret_ms=$(printf '%s\n' "$_r" | sed -n 's/^ *retention\.ms=\(-\{0,1\}[0-9]*\) .*/\1/p' | head -n 1)
            ret_bytes=$(printf '%s\n' "$_r" | sed -n 's/^ *retention\.bytes=\(-\{0,1\}[0-9]*\) .*/\1/p' | head -n 1)
        }
    else
        _env=$(k get "$dep" -o 'jsonpath={range .spec.template.spec.containers[*].env[*]}{.name}={.value}{"\n"}{end}') || die 5 "kubectl get $dep failed. $nothing"
        env_of() { printf '%s\n' "$_env" | sed -n "s/^$1=//p" | head -n 1; }
        _bs=$(env_of KAFKA_BROKERS) _user=$(env_of KAFKA_SASL_USER)
        topic=${topic:-$(env_of KAFKA_TOPIC_RAW)} group=${group:-$(env_of KAFKA_CONSUMER_GROUP)}
        _kc=${_bs%%-kafka-bootstrap.*}
        [ -n "$_user" ] && [ -n "$topic" ] && [ -n "$group" ] && [ "$_kc" != "$_bs" ] ||
            die 5 "$dep does not say where Kafka is (KAFKA_BROKERS '$_bs', KAFKA_SASL_USER '$_user', KAFKA_TOPIC_RAW '$topic', KAFKA_CONSUMER_GROUP '$group'). $nothing"
        kafka=$(k get pods -l "strimzi.io/cluster=$_kc,strimzi.io/kind=Kafka" --field-selector status.phase=Running \
            -o 'jsonpath={.items[*].metadata.name}') || die 5 "kubectl get pods failed. $nothing"
        kafka=${kafka%% *}
        [ -n "$kafka" ] || die 5 "no running broker pod of Kafka cluster '$_kc' in namespace '$ns'. $nothing"
        _kpw=$(k get secret "$_user" -o 'jsonpath={.data.password}') && _kpw=$(printf %s "$_kpw" | base64 -d) && [ -n "$_kpw" ] ||
            die 5 "cannot read the password in Secret $_user. $nothing"
        _ca=$(k get secret "$_kc-cluster-ca-cert" -o 'jsonpath={.data.ca\.crt}') && _ca=$(printf %s "$_ca" | base64 -d) && [ -n "$_ca" ] ||
            die 5 "cannot read ca.crt in Secret $_kc-cluster-ca-cert. $nothing"
        _pre="$_pre
export KAFKA_HEAP_OPTS='-Xms32m -Xmx160m'
cat >\"\$D/ca.pem\" <<'SANZU_EOF'
$_ca
SANZU_EOF
cat >\"\$D/client.properties\" <<SANZU_EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
ssl.truststore.type=PEM
ssl.truststore.location=\$D/ca.pem
SANZU_EOF
cat >>\"\$D/client.properties\" <<'SANZU_EOF'
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"$_user\" password=\"$_kpw\";
SANZU_EOF
t() { _x=\$1; shift; /opt/kafka/bin/\$_x --bootstrap-server $_bs --command-config \"\$D/client.properties\" \"\$@\" </dev/null; }"
        kafka_sh() { printf '%s\n%s\n' "$_pre" "$1" | k exec -i "$kafka" -c kafka -- sh -s; }
        # Connect's Kafka user may not read the topic's configuration: ask the Strimzi resources. A limit in bytes
        # there, or in the broker's configuration, counts as unknown; -1 (none) is Kafka's default
        retention() {
            ret_ms="" ret_bytes=""
            _r=$(k get kafkatopics.kafka.strimzi.io "$topic" -o 'jsonpath={.spec.config}') || return 0
            _b=$(k get kafkas.kafka.strimzi.io "$_kc" -o 'jsonpath={.spec.kafka.config}') || return 0
            ret_ms=$(printf '%s\n' "$_r" | sed -n 's/.*"retention\.ms": *"\{0,1\}\(-\{0,1\}[0-9]*\).*/\1/p')
            case $_r$_b in *retention.bytes*) ;; *) ret_bytes=-1 ;; esac
        }
    fi
    case $topic$group in *[!A-Za-z0-9._-]*) die 2 "topic '$topic' or group '$group' is not a Kafka name" ;; esac
}

# ------------------------------------------------------------------ the servers that must answer
# replicas_wanted: $want = how many servers must answer every query; $ALL = the SETTINGS of such a query. A server
# that does not answer fails the query. With --dropped-replica ($lost) servers that do not answer are left out, so:
#   the caller compares the number of answers with $want in EVERY query, and
#   $NOT_LOST belongs in the WHERE over a view with getMacro('replica') AS rep: the query fails if $lost answers.
# The caller sets $nothing, the end of a refusal ("Nothing raised.").
LOST_HINT="Is a server lost for good, or back with an empty disk? --dropped-replica HOST, see \"A ClickHouse server is lost for good\" in docs/operations-runbook.md."
# the replicated tables that hold the sink's rows and its generation
_seven="'flows_local', 'flows_1m_local', 'flows_5m_local', 'flows_1h_local', 'flows_distinct_5m_local', 'flows_distinct_1h_local', 'sink_generation'"
check_lost_name() { case $lost in *[!A-Za-z0-9._-]*) die 2 "--dropped-replica must be a host name as system.clusters lists it" ;; esac; }
replicas_wanted() {
    ALL="SETTINGS skip_unavailable_shards = 0"
    listed=$(ch "SELECT host_name FROM system.clusters WHERE cluster = getMacro('cluster') ORDER BY shard_num, replica_num FORMAT TSV") || die 5 "cannot query ClickHouse on $server. $nothing"
    want=$(printf '%s\n' "$listed" | grep -c . || true)
    [ "$want" -ge 1 ] || die 5 "system.clusters on $server lists no replica. $nothing"
    NOT_LOST="throwIf(rep = '$lost', 'the dropped replica answers') = 0"
    [ -z "$lost" ] || lost_is_gone
}
# lost_is_gone: refuses (5) unless $lost is listed, does not answer, every other server does, and Keeper lists it no
# more for any of the seven replicated tables. Then $want is one less. Names: {replica} is the Keeper name in six
# tables, '{shard}-{replica}' in sink_generation. That {replica} is also system.clusters.host_name is not assumed:
# every server that answers must say so, and a name in Keeper that belongs to no such server is a refusal.
# If $lost answers but lacks some of the seven tables (back with an empty disk), that is a refusal (5) too, but with
# the same commands, for the tables it lacks. A table that it has is in use there, even without a row. None are
# printed if it has any row: then its disk is not empty.
lost_is_gone() {
    # one quick try to connect: the default waits 3 s for the lost server in every query, and the clock check would
    # always be a slow one. A server that is there and misses it counts as silent: a refusal
    ALL="SETTINGS skip_unavailable_shards = 1, connections_with_failover_max_tries = 1, connect_timeout_with_failover_ms = 500, connect_timeout_with_failover_secure_ms = 500"
    printf '%s\n' "$listed" | grep -Fqx -e "$lost" || die 5 "$lost is not in system.clusters, which lists: $(echo $listed). If it was removed, --dropped-replica is not needed. $nothing"
    # per server that answers: {replica}, its own entry in system.clusters, {shard}, how many of the seven tables, is it in the shard of $lost
    _up=$(ch "SELECT rep, me, shard, n, near FROM clusterAllReplicas('{cluster}', view(
                SELECT getMacro('replica') AS rep, getMacro('shard') AS shard,
                       (SELECT arrayStringConcat(groupArray(host_name), ',') FROM system.clusters WHERE cluster = getMacro('cluster') AND is_local) AS me,
                       (SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster') AND host_name = '$lost'
                           AND shard_num IN (SELECT shard_num FROM system.clusters WHERE cluster = getMacro('cluster') AND is_local)) AS near,
                       (SELECT uniqExact(table) FROM system.replicas WHERE database = 'sanzu' AND table IN ($_seven)) AS n))
              ORDER BY rep $ALL FORMAT TSV") || _up=""
    [ -n "$_up" ] || die 5 "cannot ask the servers who they are. $nothing"
    _bad=$(echo "$_up" | awk -F'\t' '$1 != $2 {print $1 " is " ($2 == "" ? "nobody" : $2) " in system.clusters;"}')
    [ -z "$_bad" ] || die 5 "the {replica} macro and system.clusters name servers differently: $_bad the name of $lost in Keeper is not certain. $nothing"
    _lacks=""
    _has=$(echo "$_up" | awk -F'\t' -v l="$lost" '$1 == l {print $4; exit}')
    case $_has in
        '') ;;   # it does not answer
        7) die 5 "$lost answers: it is not lost. Run without --dropped-replica. $nothing" ;;
        *)
            _lacks=$(ch "SELECT n, toString(r) FROM clusterAllReplicas('{cluster}', view(SELECT getMacro('replica') AS rep,
                           (SELECT sum(rows) FROM system.parts WHERE database = 'sanzu') AS r,
                           (SELECT arrayStringConcat(arrayFilter(x -> NOT has(names, x), [$_seven]), ' ') FROM (SELECT groupArray(name) AS names FROM system.tables WHERE database = 'sanzu')) AS n))
                         WHERE rep = '$lost' $ALL FORMAT TSV") && [ -n "$_lacks" ] || die 5 "$lost answers, but not which tables and rows it has. $nothing"
            _rows=${_lacks##*"$(printf '\t')"}; _lacks=${_lacks%"$(printf '\t')"*}
            [ "$_rows" = 0 ] || die 5 "$lost answers and has $_rows rows in database sanzu, but not all seven replicated tables (it lacks: $_lacks). It is not lost and not empty: no command is printed for it. Find out why these tables are missing. $nothing"
            [ -n "$_lacks" ] || die 5 "$lost has all seven tables by now. Run this again. $nothing" ;;
    esac
    for _h in $listed; do
        [ "$_h" = "$lost" ] || echo "$_up" | cut -f1 | grep -Fqx -e "$_h" || die 5 "$_h does not answer either. Only $lost may be missing. $nothing"
    done
    _bad=$(echo "$_up" | awk -F'\t' -v l="$lost" '$4 != 7 && $1 != l {print $1 " has " $4 ";"}')
    [ -z "$_bad" ] || die 5 "every other server must have the seven replicated tables: $_bad $nothing"
    _shard=$(echo "$_up" | awk -F'\t' -v l="$lost" '$5 == 1 && $1 != l {print $3; exit}')
    [ -n "$_shard" ] || die 5 "no other server of the shard of $lost is left: its tables in Keeper cannot be found this way. $nothing"
    # per table and Keeper path: a server that has it, and the names Keeper lists that are no server that answered
    _left=$(ch "SELECT t.table, t.h, length(z.names), arrayStringConcat(arraySort(arrayFilter(x -> NOT has(t.known, x), z.names)), ',')
                FROM (SELECT table, zookeeper_path AS p, min(rep) AS h, groupArray(replica_name) AS known
                      FROM clusterAllReplicas('{cluster}', view(SELECT getMacro('replica') AS rep, table, zookeeper_path, replica_name
                           FROM system.replicas WHERE database = 'sanzu' AND table IN ($_seven))) GROUP BY table, p) AS t
                LEFT JOIN (SELECT path, groupArray(name) AS names FROM system.zookeeper WHERE path IN (
                           SELECT DISTINCT zookeeper_path || '/replicas' FROM clusterAllReplicas('{cluster}', system.replicas)
                           WHERE database = 'sanzu' AND table IN ($_seven)) GROUP BY path) AS z ON z.path = t.p || '/replicas'
                ORDER BY table, p $ALL FORMAT TSV" | tr '\t' ' ') || _left=""
    _n=$(echo "$_up" | awk -F'\t' -v l="$lost" '$1 != l {print $3}' | sort -u | grep -c .)
    [ "$(printf '%s\n' "$_left" | awk '$3 > 0' | grep -c .)" = $((6 * _n + 1)) ] || die 5 "cannot read from Keeper which replicas the seven tables have. $nothing"
    _cmds=$(echo "$_left" | awk -v l="$lost" -v s="$_shard" '$4 != "" {k = split($4, a, ","); for (i = 1; i <= k; i++) {
        if (a[i] == ($1 == "sink_generation" ? s "-" l : l)) printf "  on %s: SYSTEM DROP REPLICA '\''%s'\'' FROM TABLE sanzu.%s\n", $2, a[i], $1
        else printf "  unknown replica %s of sanzu.%s (seen from %s)\n", a[i], $1, $2}}')
    if [ -n "$_lacks" ]; then
        _next="clickhouse/rebuild_tables.sh with --server $lost, then clickhouse/raise_generation.sh WITHOUT --dropped-replica"
        [ -n "$_cmds" ] || die 5 "$lost answers, but lacks these tables: $_lacks. Keeper no longer lists it for them. Run $_next. $nothing"
        die 5 "$lost answers, but lacks these tables: $_lacks. It came back with an empty disk, and Keeper still lists its old replicas:
$_cmds
Run each command on the server named or another one of its shard: elsewhere, or with a wrong name, it reports success and does nothing. Then $_next. $nothing"
    fi
    [ -z "$_cmds" ] || die 5 "Keeper still lists replicas that do not answer:
$_cmds
Run each command on the server named or another one of its shard: elsewhere, or with a wrong name, it reports success and does nothing. $nothing"
    want=$((want - 1))
    say "WARN: going on without $lost: it does not answer, and Keeper no longer lists it. The other $want server(s) must answer everything."
}
