# shellcheck shell=sh disable=SC2154,SC2034  # variables of the caller
# Sourced by raise_generation.sh and verify_rollups.sh (POSIX sh): how the operator scripts reach ClickHouse in
# the Docker stack or a Helm release. Not a command.
#
# The caller sets: mode (docker|helm), project, ns, release, chi, secret, ROOT, ENV_FILE, and defines
# die STATUS MESSAGE... . open_clickhouse then sets: server (container or pod); for Helm also sel, dep (the
# Connect Deployment) and fullname; and defines ch SQL [client args...], which runs SQL as the admin user.
# Exit statuses used here: 2 usage or a missing tool, 5 no access.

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
        server=$(docker ps -q --filter "label=com.docker.compose.project=$project" \
            --filter "label=com.docker.compose.service=clickhouse-01") || die 5 "docker ps failed"
        server=$(echo "$server" | head -n 1)
        # Also the proof that the project name is right: with a wrong one no Connect would be found either.
        [ -n "$server" ] || die 5 "no running clickhouse-01 in Compose project '$project' (--project)"
        # SQL on stdin, as the Docker stack's passwordless admin
        ch() { _sql=$1; shift; printf '%s\n' "$_sql" | docker exec -i "$server" clickhouse-client --user default "$@"; }
        return
    fi
    sel="app.kubernetes.io/instance=$release,app.kubernetes.io/component"
    dep=$(k get deployment -l "$sel=connect" -o name) || die 5 "kubectl get deployment failed"
    [ "$(echo "$dep" | grep -c .)" = 1 ] || die 5 "expected one Connect Deployment of release '$release' in namespace '$ns', found: '$(echo $dep)'"
    fullname=${dep##*/}; fullname=${fullname%-connect}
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
}
