#!/bin/sh
# Create the tables of database sanzu again on a ClickHouse server that came back with an empty disk, from the
# definitions on another server of its shard. Replication then fetches the rows.
# The migrations cannot do this: clickhouse/migrate.sh skips every migration that the other servers have recorded.
# The procedure: docs/operations-runbook.md, "A ClickHouse server is lost for good".
#
# Usage:
#   clickhouse/rebuild_tables.sh --docker [--project NAME] --server HOST
#   clickhouse/rebuild_tables.sh --helm --namespace NS --release NAME --server HOST
#   ... --server HOST --definitions-from OTHER      the first server of a NEW shard
#
#   --server HOST         the rebuilt server, as system.clusters lists it (Docker: clickhouse-02; Kubernetes: the pod name
#                         without the last -0, for example chi-sanzu-sanzu-0-1). It must be running
#   --definitions-from OTHER   only for a new shard, where no server has the tables yet: take the definitions from OTHER, a
#                         server of another shard. Every definition is checked before anything is created: its Keeper
#                         path must contain {shard}, so that HOST cannot join the replication of the old shard
#   --project, --chi, --secret   as for raise_generation.sh
#   -h, --help
#
# It only creates what is missing, and drops no table and no row. So it can be run again at any time, and where the
# Kubernetes operator has created the tables already it has nothing to do. Before it creates
# sanzu.schema_migrations it removes HOST's old entry for that one table from Keeper (SYSTEM DROP REPLICA). The old
# entries of the seven other replicated tables must be gone already: raise_generation.sh --dropped-replica sees to that.
# With --definitions-from it removes nothing from Keeper.
#
# Exit status:
#   0  HOST has every table and view that the other server has
#   1  some could not be created: the messages of ClickHouse are printed. Repair the cause, run this again
#   2  usage, or a needed tool is missing
#   3  Connect or a DLQ replay is not at 0: nothing done
#   5  could not check: HOST does not answer, no other server of its shard does, or that one has no complete set of
#      tables: nothing done. With --definitions-from also: a definition, a {shard} macro or a server is not as it must be
set -eu

ROOT=$(cd "$(dirname "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
mode="" project="" ns="" release="" chi="" secret="" lost="" from="" nothing="Nothing done."

say() { echo "rebuild_tables: $*" >&2; }
die() { _c=$1; shift; echo "rebuild_tables: ERROR: $*" >&2; exit "$_c"; }
usage() { sed -n '2,/^set -eu$/{/^set -eu$/d;s/^# \{0,1\}//;p;}' "$0"; }
. "$ROOT/clickhouse/operator_lib.sh"

while [ $# -gt 0 ]; do
    case $1 in
        --docker) mode=${mode:+both}; mode=${mode:-docker} ;;
        --helm) mode=${mode:+both}; mode=${mode:-helm} ;;
        -h|--help) usage; exit 0 ;;
        --project|--namespace|--release|--chi|--secret|--server|--definitions-from)
            [ $# -ge 2 ] && [ -n "$2" ] || die 2 "$1 needs a value"
            case $1 in
                --project) project=$2 ;;
                --namespace) ns=$2 ;;
                --release) release=$2 ;;
                --chi) chi=$2 ;;
                --secret) secret=$2 ;;
                --server) lost=$2 ;;   # so that open_clickhouse takes another one
                --definitions-from) from=$2 ;;
            esac
            shift ;;
        *) die 2 "unknown argument '$1' (--help)" ;;
    esac
    shift
done
[ -n "$lost" ] || die 2 "--server is required"
case $lost$from in *[!A-Za-z0-9._-]*) die 2 "--server and --definitions-from must be host names as system.clusters lists them" ;; esac
check_target
open_clickhouse
connect_at_zero

# ------------------------------------------------------------------ the server, and another one of its shard
NEW="Is $lost the first server of a new shard? Then give --definitions-from OTHER, a server of another shard (--help)."
me=""
who() { # $me = "{replica} {shard}" of $lost
    me=$(on "$lost" "SELECT getMacro('replica'), getMacro('shard') FORMAT TSV" | tr '\t' ' ') && [ -n "$me" ] || die 5 "$lost does not answer. Start it first. $nothing"
    [ "${me%% *}" = "$lost" ] || die 5 "the {replica} macro of $lost is '${me%% *}': its name in Keeper is not certain. $nothing"
}
LIST="SELECT name FROM system.tables WHERE database = 'sanzu' ORDER BY engine LIKE '%View%', engine = 'Distributed', name FORMAT TSV"
has_all() { # is the list $1 a complete set of tables?
    for _t in flows_local flows_1m_local flows_5m_local flows_1h_local flows_distinct_5m_local flows_distinct_1h_local sink_generation schema_migrations; do
        printf '%s\n' "$1" | grep -Fqx "$_t" || return 1
    done
}
peer="" names=""
if [ -z "$from" ]; then
    near=$(ch "SELECT host_name FROM system.clusters WHERE cluster = getMacro('cluster') AND host_name != '$lost' AND shard_num IN (
                 SELECT shard_num FROM system.clusters WHERE cluster = getMacro('cluster') AND host_name = '$lost') ORDER BY replica_num FORMAT TSV") ||
        die 5 "cannot read system.clusters. $nothing"
    [ -n "$near" ] || die 5 "system.clusters lists no other server in the shard of '$lost', or not '$lost' itself. $nothing $NEW"
    who
    for h in $near; do
        [ "$(on "$h" "SELECT getMacro('shard')" 2>/dev/null || true)" = "${me#* }" ] || continue
        names=$(on "$h" "$LIST") || continue
        ! has_all "$names" || { peer=$h; break; }
    done
    [ -n "$peer" ] || die 5 "no other server of the shard of $lost answers with a complete set of tables (asked: $(echo $near)). $nothing $NEW"
else
    # The path of a table differs between shards only by the {shard} macro. So every listed server must answer, and the
    # macro must be the same in the shard of $lost and another one everywhere else: a copied macros.xml would join $lost
    # to the old shard.
    listed=$(ch "SELECT host_name, shard_num IN (SELECT shard_num FROM system.clusters WHERE cluster = getMacro('cluster') AND host_name = '$lost') AS own
                 FROM system.clusters WHERE cluster = getMacro('cluster') ORDER BY shard_num, replica_num FORMAT TSV" | tr '\t' ' ') && [ -n "$listed" ] ||
        die 5 "cannot read system.clusters. $nothing"
    printf '%s\n' "$listed" | grep -Fqx "$lost 1" || die 5 "system.clusters lists no '$lost'. $nothing"
    ! printf '%s\n' "$listed" | grep -Fqx "$from 1" || die 5 "$from is in the shard of $lost, and --definitions-from is for a server of another shard. $nothing"
    printf '%s\n' "$listed" | grep -Fqx "$from 0" || die 5 "system.clusters lists no '$from'. $nothing"
    who
    for h in $(printf '%s\n' "$listed" | sed 's/ /=/'); do
        own=${h#*=} h=${h%=*}
        [ "$h" != "$lost" ] || continue
        shard=$(on "$h" "SELECT getMacro('shard')") && [ -n "$shard" ] || die 5 "$h does not answer, and every server must. $nothing"
        if [ "$own" = 1 ]; then
            [ "$shard" = "${me#* }" ] || die 5 "$h is in the shard of $lost, but its {shard} macro is '$shard' and that of $lost '${me#* }'. $nothing"
            names=$(on "$h" "$LIST") || die 5 "$h does not answer, and every server must. $nothing"
            ! has_all "$names" || die 5 "$h is in the shard of $lost and has all tables: run this without --definitions-from. $nothing"
        else
            [ "$shard" != "${me#* }" ] || die 5 "$h is in another shard than $lost, but both have the {shard} macro '$shard': $lost would join the replication of that shard. Correct its macros first. $nothing"
        fi
    done
    names=$(on "$from" "$LIST") && has_all "$names" || die 5 "$from has no complete set of tables. $nothing"
    peer=$from
fi
definition() { # $sql = how $peer defines table $1. With --definitions-from refuses (status $2) what could lead to another shard
    sql=$(on "$peer" "SELECT create_table_query FROM system.tables WHERE database = 'sanzu' AND name = '$1' FORMAT TSVRaw") && [ -n "$sql" ] ||
        die "$2" "cannot read the definition of $1 on $peer. $nothing"
    [ -n "$from" ] || return 0
    # Every Replicated...MergeTree in the text, also inside a view, needs ('path', 'name'; other engines: only those without a Keeper path
    _bad=$(printf '%s\n' "$sql" | tr '\n' ' ' | awk -v t="$1" -v q="'" '{
        s = $0; n = 0
        while (match(s, /Replicated[A-Za-z]*MergeTree/)) {
            n++; s = substr(s, RSTART + RLENGTH)
            if (split(s, a, q) < 5 || a[1] != "(" || a[3] !~ /^, *$/) { print "its Keeper path is not readable"; exit }
            if (t == "sink_generation") ok = a[2] == "/clickhouse/tables/global/sanzu/sink_generation" && a[4] == "{shard}-{replica}"
            else ok = index(a[2], "{shard}") && index(a[4], "{replica}")
            if (!ok) { print "its Keeper path is " q a[2] q " with the replica name " q a[4] q; exit }
        }
        if (n || $0 ~ /^CREATE (MATERIALIZED )?VIEW /) exit
        if (!match($0, / ENGINE = [A-Za-z0-9]+/)) { print "it has no engine"; exit }
        e = substr($0, RSTART + 10, RLENGTH - 10)
        if (e != "Distributed" && e !~ /MergeTree$/) print "its engine is " e
    }') || _bad="it could not be checked"
    [ -z "$_bad" ] || die "$2" "the definition of sanzu.$1 on $peer is not safe for another shard: $_bad. $nothing"
}
missing() { # $left = what $peer has and $lost has not, in the order to create it
    _have=$(on "$lost" "$LIST") || die "$1" "$lost does not answer any more. $nothing"
    left=$(printf '%s\n' "$names" | while read -r _t; do printf '%s\n' "$_have" | grep -Fqx -e "$_t" || printf '%s\n' "$_t"; done)
}
missing 5
[ -n "$left" ] || { say "$lost has all $(printf '%s\n' "$names" | grep -c .) tables and views of $peer: nothing to do."; exit 0; }

[ -z "$from" ] || for t in $left; do definition "$t" 5; done

# ------------------------------------------------------------------ create, views last
nothing="Some tables may have been created. Run this again."
say "creating on $lost what $peer has: $(echo $left)"
on "$lost" "CREATE DATABASE IF NOT EXISTS sanzu" || die 1 "cannot create the database on $lost. $nothing"
if [ -z "$from" ] && printf '%s\n' "$left" | grep -Fqx schema_migrations; then
    # its CREATE fails while Keeper lists the old replica; nothing else removes that one
    on "$peer" "SYSTEM DROP REPLICA '$lost' FROM TABLE sanzu.schema_migrations" ||
        die 1 "Keeper still holds the old session of $lost (it ends by itself, after a crash later than after a stop). Wait a minute. $nothing"
fi
for _try in 1 2 3; do   # what depends on another object succeeds in a later round
    errors=""
    for t in $left; do
        definition "$t" 1
        err=$(on "$lost" "$sql" 2>&1 >/dev/null) || errors="$errors
  $t: $(printf '%s\n' "$err" | head -n 3)"
    done
    missing 1
    [ -n "$left" ] || break
done
[ -z "$left" ] || [ -z "$from" ] || die 1 "still missing on $lost: $(echo $left)$errors
If a message says that the replica already exists, Keeper has an entry of an earlier server with this name and {shard}: then this is no new shard. $nothing"
[ -z "$left" ] || die 1 "still missing on $lost: $(echo $left)$errors
If a message says that the replica already exists, Keeper still has the old entry of $lost for that table: clickhouse/raise_generation.sh --check --dropped-replica $lost (plus --docker or --helm as here) raises nothing and prints the commands that remove it. $nothing"
ok="OK: $lost has all $(printf '%s\n' "$names" | grep -c .) tables and views of $peer."
if [ -n "$from" ]; then
    say "$ok They are new and empty, sanzu.schema_migrations too. The old shards keep their rows."
    say "Next: go on with the procedure for a changed shard layout. Connect stays stopped until the generation is raised."
else
    say "$ok The rows follow by replication."
    say "Next: clickhouse/raise_generation.sh --check must end with 0 before you start Connect."
fi
