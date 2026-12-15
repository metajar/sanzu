#!/bin/sh
# Raise the generation of the exactly-once sink (sanzu.sink_generation, migration 0217; docs/delivery.md).
#
# When: after rows of sanzu.flows or of a table its views fill were deleted, dropped, detached or truncated for
# a day that Connect still writes or will replay; after a restore; after a replica was lost with data on it.
# Do the delete first, with Connect at 0, then run this, then start Connect. Until --wait-minutes have passed
# Connect runs but holds: it inserts nothing, then goes on from Kafka.
#
# Usage:
#   clickhouse/raise_generation.sh --docker [--project NAME] --reason TEXT [options]
#   clickhouse/raise_generation.sh --helm --namespace NS --release NAME --reason TEXT [options]
#
#   --docker              the Docker stack. Stop Connect first: docker compose ... stop connect
#     --project NAME      Compose project (default: COMPOSE_PROJECT_NAME, from the environment or ./.env
#                         (ENV_FILE), else docker)
#   --helm                a Helm release, through kubectl (its current context). Scale Connect to 0 first:
#                         kubectl -n NS scale deploy/RELEASE-connect --replicas=0
#     --namespace NS, --release NAME
#     --chi NAME          ClickHouseInstallation (default: found by the fullname; needed with clickhouse.name)
#     --secret NAME       Secret with admin-password (default <fullname>-clickhouse-users; needed with
#                         clickhouse.auth.existingSecret)
#   --reason TEXT         why, stored in the table (required)
#   --wait-minutes N      the new generation is usable N minutes from now (default 15, 0 to 1440). 15 covers an
#                         INSERT of the old generation that is still on its way. 0 is for tests only
#   --confirm-seconds N   how long to wait until every replica shows the new generation (default 60)
#   --check               run the checks, raise nothing
#   -h, --help
#
# It refuses to raise unless Connect and the DLQ replay are stopped, every replica answers and none runs an
# INSERT by sanzu_ingest. On success the only line on stdout is the new generation; messages go to stderr.
#
# Exit status:
#   0  raised, and every replica of every shard shows it (--check: all checks passed)
#   2  usage, or a needed tool is missing
#   3  Connect or a DLQ replay is not at 0: nothing raised
#   4  an INSERT by sanzu_ingest is running: nothing raised
#   5  a check could not be made (a replica down or read-only, no migration 0217, no access): nothing raised
#   6  the INSERT was sent, but not every replica is known to show it: do NOT start Connect; repair the replica
#      and run this again (one more raise does no harm)
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
mode="" project="" ns="" release="" chi="" secret="" reason="" wait_min=15 confirm=60 check=0

say() { echo "raise_generation: $*" >&2; }
die() { _c=$1; shift; echo "raise_generation: ERROR: $*" >&2; exit "$_c"; }
usage() { sed -n '2,/^set -eu$/{/^set -eu$/d;s/^# \{0,1\}//;p;}' "$0"; }
is_number() { case $1 in ''|*[!0-9]*|??????*) return 1 ;; esac; }

while [ $# -gt 0 ]; do
    case $1 in
        --docker) mode=${mode:+both}; mode=${mode:-docker} ;;
        --helm) mode=${mode:+both}; mode=${mode:-helm} ;;
        --check) check=1 ;;
        -h|--help) usage; exit 0 ;;
        --project|--namespace|--release|--chi|--secret|--reason|--wait-minutes|--confirm-seconds)
            [ $# -ge 2 ] || die 2 "$1 needs a value"
            case $1 in
                --project) project=$2 ;;
                --namespace) ns=$2 ;;
                --release) release=$2 ;;
                --chi) chi=$2 ;;
                --secret) secret=$2 ;;
                --reason) reason=$2 ;;
                --wait-minutes) wait_min=$2 ;;
                --confirm-seconds) confirm=$2 ;;
            esac
            shift ;;
        *) die 2 "unknown argument '$1' (--help)" ;;
    esac
    shift
done
case $mode in docker|helm) ;; *) die 2 "give --docker or --helm (--help)" ;; esac
[ "$check" = 1 ] || [ -n "$reason" ] || die 2 "--reason is required"
# Passed as a query parameter, which ClickHouse reads with escapes.
case $reason in *\\*) die 2 "--reason must not contain a backslash" ;; esac
[ "$(printf %s "$reason" | tr -d '[:cntrl:]')" = "$reason" ] || die 2 "--reason must be one line without control characters"
is_number "$wait_min" && [ "$wait_min" -le 1440 ] || die 2 "--wait-minutes must be a number from 0 to 1440"
is_number "$confirm" && [ "$confirm" -ge 1 ] || die 2 "--confirm-seconds must be a number above 0"
if [ "$mode" = helm ]; then
    [ -n "$ns" ] && [ -n "$release" ] || die 2 "--helm needs --namespace and --release"
    command -v kubectl >/dev/null || die 2 "kubectl not found"
else
    command -v docker >/dev/null || die 2 "docker not found"
    [ -n "$project" ] || project=${COMPOSE_PROJECT_NAME:-}
    [ -n "$project" ] || [ ! -f "$ENV_FILE" ] || project=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$ENV_FILE" | tail -n 1)
    project=${project:-docker}
fi

# ------------------------------------------------------------------ where ClickHouse is, and Connect at 0
# connect_at_zero: exit 3 if anything that writes as sanzu_ingest is up. Called again right before the raise.
if [ "$mode" = docker ]; then
    server=$(docker ps -q --filter "label=com.docker.compose.project=$project" \
        --filter "label=com.docker.compose.service=clickhouse-01") || die 5 "docker ps failed"
    server=$(echo "$server" | head -n 1)
    # Also the proof that the project name is right: with a wrong one no Connect would be found either.
    [ -n "$server" ] || die 5 "no running clickhouse-01 in Compose project '$project' (--project)"
    connect_at_zero() {
        # running, paused and restarting containers: docker ps without -a lists all three
        _up=$(docker ps --format '{{.Names}}' --filter "label=com.docker.compose.project=$project" \
            --filter "label=com.docker.compose.service=connect") || die 5 "docker ps failed"
        [ -z "$_up" ] || die 3 "Connect is not stopped: $(echo $_up). Run docker compose ... stop connect. Nothing raised."
        # make dlq-replay runs the Connect image outside Compose, on the stack's network
        _up=$(docker ps --format '{{.Names}} {{.Image}}' --filter "network=${project}_default") || die 5 "docker ps failed"
        _up=$(echo "$_up" | sed -n 's/ [^ ]*sanzu-connect[^ ]*$//p')
        [ -z "$_up" ] || die 3 "a container with the Connect image runs on the stack's network (a DLQ replay?): $(echo $_up). Nothing raised."
    }
    # ch SQL [client args...]: SQL on stdin, as the Docker stack's passwordless admin
    ch() { _sql=$1; shift; printf '%s\n' "$_sql" | docker exec -i "$server" clickhouse-client --user default "$@"; }
else
    k() { kubectl -n "$ns" "$@"; }
    sel="app.kubernetes.io/instance=$release,app.kubernetes.io/component"
    dep=$(k get deployment -l "$sel=connect" -o name) || die 5 "kubectl get deployment failed"
    [ "$(echo "$dep" | grep -c .)" = 1 ] || die 5 "expected one Connect Deployment of release '$release' in namespace '$ns', found: '$(echo $dep)'"
    fullname=${dep##*/}; fullname=${fullname%-connect}
    connect_at_zero() {
        _n=$(k get "$dep" -o 'jsonpath={.spec.replicas}') || die 5 "kubectl get $dep failed"
        [ "$_n" = 0 ] || die 3 "$dep has replicas: $_n. Run kubectl -n $ns scale $dep --replicas=0. Nothing raised."
        # Terminating pods are listed too, and may still be inserting
        for _c in connect dlq-replay; do
            _up=$(k get pods -l "$sel=$_c" --field-selector 'status.phase!=Succeeded,status.phase!=Failed' -o name) || die 5 "kubectl get pods failed"
            [ -z "$_up" ] || die 3 "$_c pods still exist: $(echo $_up). Wait until they are gone. Nothing raised."
        done
    }
    server=$(k get pods -l "clickhouse.altinity.com/chi=${chi:-$fullname}" --field-selector status.phase=Running \
        -o 'jsonpath={.items[*].metadata.name}') || die 5 "kubectl get pods failed"
    server=${server%% *}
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
fi
connect_at_zero

# ------------------------------------------------------------------ checks in ClickHouse, on every replica
# skip_unavailable_shards = 0: a replica that does not answer fails the query, it is never left out.
ALL="SETTINGS skip_unavailable_shards = 0"
want=$(ch "SELECT count() FROM system.clusters WHERE cluster = getMacro('cluster') FORMAT TSV") || die 5 "cannot query ClickHouse on $server. Nothing raised."
is_number "$want" && [ "$want" -ge 1 ] || die 5 "system.clusters on $server lists no replica (got '$want'). Nothing raised."

state=$(ch "SELECT count(), uniqExact(zookeeper_path), countIf(is_readonly)
            FROM clusterAllReplicas('{cluster}', system.replicas)
            WHERE database = 'sanzu' AND table = 'sink_generation' $ALL FORMAT TSV" | tr '\t' ' ') || state=""
[ -n "$state" ] || die 5 "cannot read system.replicas on all $want replicas (one down?). Nothing raised."
[ "$state" = "$want 1 0" ] || die 5 "sanzu.sink_generation must be on all $want replicas, under one Keeper path, none read-only;" \
    "found (replicas, paths, read-only): $state. Has migration 0217 run? Nothing raised."

# A forwarded INSERT may run under another user on the receiving replica: initial_user is who sent it.
running=$(ch "SELECT hostName(), query_id, round(elapsed) FROM clusterAllReplicas('{cluster}', system.processes)
              WHERE (user = 'sanzu_ingest' OR initial_user = 'sanzu_ingest') AND query_kind = 'Insert' $ALL FORMAT TSV") ||
    die 5 "cannot read system.processes on every replica. Nothing raised."
[ -z "$running" ] || die 4 "INSERTs by sanzu_ingest are still running (replica, query_id, seconds):
$running
Wait for them to end, then run this again. Nothing raised."

gen=$(ch "SELECT greatest(toUInt64(toUnixTimestamp(now())), toUInt64(max(gen)) + 1)
          FROM clusterAllReplicas('{cluster}', sanzu.sink_generation) $ALL FORMAT TSV") ||
    die 5 "cannot read sanzu.sink_generation on every replica. Nothing raised."
case $gen in ''|*[!0-9]*) die 5 "unexpected new generation '$gen'. Nothing raised." ;; esac
[ "$gen" -le 4294967295 ] || die 5 "the new generation $gen does not fit UInt32. Nothing raised."

if [ "$check" = 1 ]; then
    say "checks passed on $want replica(s); the next generation would be $gen. Nothing raised (--check)."
    exit 0
fi

# ------------------------------------------------------------------ raise, then confirm
connect_at_zero
ch "INSERT INTO sanzu.sink_generation (gen, usable_from, at, reason)
    SELECT {gen:UInt32}, now() + toIntervalMinute({wait:UInt32}), now(), {reason:String}" \
    "--param_gen=$gen" "--param_wait=$wait_min" "--param_reason=$reason" ||
    die 6 "the INSERT of generation $gen failed; it may or may not be stored. Do NOT start Connect. Repair, then run this again."

end=$(( $(date +%s) + confirm ))
while :; do
    # one row per replica, also from one whose table is still empty
    shown=$(ch "SELECT h, g, u FROM clusterAllReplicas('{cluster}', view(
                  SELECT hostName() AS h, max(gen) AS g, countIf(gen = $gen) AS n,
                         argMax(usable_from, (gen, usable_from)) AS u FROM sanzu.sink_generation))
                WHERE n > 0 ORDER BY h $ALL FORMAT TSV") || shown=""
    [ "$(printf '%s\n' "$shown" | grep -c .)" != "$want" ] || break
    [ "$(date +%s)" -lt "$end" ] || die 6 "generation $gen is stored, but after ${confirm}s not all $want replicas show it. These do (replica, generation, usable from):
${shown:-none, or a replica does not answer}
Do NOT start Connect: the sink could work with the old generation. Repair the missing replica (system.replicas,
system.replication_queue for sanzu.sink_generation), then run this again."
    sleep 1
done
say "generation $gen on all $want replica(s) (replica, generation, usable from):"
echo "$shown" >&2
say "Connect may be started; it holds until then."
echo "$gen"
