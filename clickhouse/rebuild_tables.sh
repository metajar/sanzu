#!/bin/sh
# Create the tables of database sanzu again on a ClickHouse server that came back with an empty disk, from the
# definitions on another server of its shard. Replication then fetches the rows.
# The migrations cannot do this: clickhouse/migrate.sh skips every migration that the other servers have recorded.
# The procedure: docs/operations-runbook.md, "A ClickHouse server is lost for good".
#
# Usage:
#   clickhouse/rebuild_tables.sh --docker [--project NAME] --server HOST
#   clickhouse/rebuild_tables.sh --helm --namespace NS --release NAME --server HOST
#
#   --server HOST         the rebuilt server, as system.clusters lists it (Docker: clickhouse-02; Kubernetes: the pod name
#                         without the last -0, for example chi-sanzu-sanzu-0-1). It must be running
#   --project, --chi, --secret   as for raise_generation.sh
#   -h, --help
#
# It only creates what is missing, and drops no table and no row. So it can be run again at any time, and where the
# Kubernetes operator has created the tables already it has nothing to do. Before it creates
# sanzu.schema_migrations it removes HOST's old entry for that one table from Keeper (SYSTEM DROP REPLICA). The old
# entries of the seven other replicated tables must be gone already: raise_generation.sh --dropped-replica sees to that.
#
# Exit status:
#   0  HOST has every table and view that the other server has
#   1  some could not be created: the messages of ClickHouse are printed. Repair the cause, run this again
#   2  usage, or a needed tool is missing
#   3  Connect or a DLQ replay is not at 0: nothing done
#   5  could not check: HOST does not answer, no other server of its shard does, or that one has no complete set of
#      tables: nothing done
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
mode="" project="" ns="" release="" chi="" secret="" lost="" nothing="Nothing done."

say() { echo "rebuild_tables: $*" >&2; }
die() { _c=$1; shift; echo "rebuild_tables: ERROR: $*" >&2; exit "$_c"; }
usage() { sed -n '2,/^set -eu$/{/^set -eu$/d;s/^# \{0,1\}//;p;}' "$0"; }
. "$ROOT/clickhouse/operator_lib.sh"

while [ $# -gt 0 ]; do
    case $1 in
        --docker) mode=${mode:+both}; mode=${mode:-docker} ;;
        --helm) mode=${mode:+both}; mode=${mode:-helm} ;;
        -h|--help) usage; exit 0 ;;
        --project|--namespace|--release|--chi|--secret|--server)
            [ $# -ge 2 ] && [ -n "$2" ] || die 2 "$1 needs a value"
            case $1 in
                --project) project=$2 ;;
                --namespace) ns=$2 ;;
                --release) release=$2 ;;
                --chi) chi=$2 ;;
                --secret) secret=$2 ;;
                --server) lost=$2 ;;   # so that open_clickhouse takes another one
            esac
            shift ;;
        *) die 2 "unknown argument '$1' (--help)" ;;
    esac
    shift
done
[ -n "$lost" ] || die 2 "--server is required"
case $lost in *[!A-Za-z0-9._-]*) die 2 "--server must be a host name as system.clusters lists it" ;; esac
check_target
open_clickhouse
connect_at_zero

# ------------------------------------------------------------------ the server, and another one of its shard
near=$(ch "SELECT host_name FROM system.clusters WHERE cluster = getMacro('cluster') AND host_name != '$lost' AND shard_num IN (
             SELECT shard_num FROM system.clusters WHERE cluster = getMacro('cluster') AND host_name = '$lost') ORDER BY replica_num FORMAT TSV") ||
    die 5 "cannot read system.clusters. $nothing"
[ -n "$near" ] || die 5 "system.clusters lists no other server in the shard of '$lost', or not '$lost' itself. $nothing"
me=$(on "$lost" "SELECT getMacro('replica'), getMacro('shard') FORMAT TSV" | tr '\t' ' ') && [ -n "$me" ] || die 5 "$lost does not answer. Start it first. $nothing"
[ "${me%% *}" = "$lost" ] || die 5 "the {replica} macro of $lost is '${me%% *}': its name in Keeper is not certain. $nothing"
LIST="SELECT name FROM system.tables WHERE database = 'sanzu' ORDER BY engine LIKE '%View%', engine = 'Distributed', name FORMAT TSV"
peer="" names=""
for h in $near; do
    [ "$(on "$h" "SELECT getMacro('shard')" 2>/dev/null || true)" = "${me#* }" ] || continue
    names=$(on "$h" "$LIST") || continue
    n=0
    for t in flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local sink_generation schema_migrations; do
        ! printf '%s\n' "$names" | grep -Fqx "$t" || n=$((n + 1))
    done
    [ "$n" != 8 ] || { peer=$h; break; }
done
[ -n "$peer" ] || die 5 "no other server of the shard of $lost answers with a complete set of tables (asked: $(echo $near)). $nothing"
missing() { # $left = what $peer has and $lost has not, in the order to create it
    _have=$(on "$lost" "$LIST") || die "$1" "$lost does not answer any more. $nothing"
    left=$(printf '%s\n' "$names" | while read -r _t; do printf '%s\n' "$_have" | grep -Fqx -e "$_t" || printf '%s\n' "$_t"; done)
}
missing 5
[ -n "$left" ] || { say "$lost has all $(printf '%s\n' "$names" | grep -c .) tables and views of $peer: nothing to do."; exit 0; }

# ------------------------------------------------------------------ create, views last
nothing="Some tables may have been created. Run this again."
say "creating on $lost what $peer has: $(echo $left)"
on "$lost" "CREATE DATABASE IF NOT EXISTS sanzu" || die 1 "cannot create the database on $lost. $nothing"
if printf '%s\n' "$left" | grep -Fqx schema_migrations; then
    # its CREATE fails while Keeper lists the old replica; nothing else removes that one
    on "$peer" "SYSTEM DROP REPLICA '$lost' FROM TABLE sanzu.schema_migrations" ||
        die 1 "Keeper still holds the old session of $lost (it ends by itself, after a crash later than after a stop). Wait a minute. $nothing"
fi
for _try in 1 2 3; do   # what depends on another object succeeds in a later round
    errors=""
    for t in $left; do
        sql=$(on "$peer" "SELECT create_table_query FROM system.tables WHERE database = 'sanzu' AND name = '$t' FORMAT TSVRaw") && [ -n "$sql" ] ||
            die 1 "cannot read the definition of $t on $peer. $nothing"
        err=$(on "$lost" "$sql" 2>&1 >/dev/null) || errors="$errors
  $t: $(printf '%s\n' "$err" | head -n 3)"
    done
    missing 1
    [ -n "$left" ] || break
done
[ -z "$left" ] || die 1 "still missing on $lost: $(echo $left)$errors
If a message says that the replica already exists, Keeper still has the old entry of $lost for that table: run on $peer SYSTEM DROP REPLICA '$lost' FROM TABLE sanzu.TABLE (for sink_generation '${me#* }-$lost'). $nothing"
say "OK: $lost has all $(printf '%s\n' "$names" | grep -c .) tables and views of $peer. The rows follow by replication."
say "Next: clickhouse/raise_generation.sh --check must end with 0 before you start Connect."
