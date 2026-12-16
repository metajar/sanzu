#!/bin/sh
# Sanzu ClickHouse migration runner (POSIX sh + clickhouse-client).
# Runs as the `clickhouse-migrate` service (Docker) or a Job (Kubernetes).
#
# Env: CLICKHOUSE_HOST (clickhouse-01), CLICKHOUSE_PORT (9000), CLICKHOUSE_USER (default),
#      CLICKHOUSE_PASSWORD (''), MIGRATIONS_DIR (/migrations), CLUSTER (sanzu),
#      WAIT_TIMEOUT seconds (180).
#
# `sanzu.schema_migrations` is replicated PER SHARD (one Keeper path per shard), and CLICKHOUSE_HOST
# may be a Service that reaches any shard, so one connection's records say nothing about another's.
# The runner therefore (docs/schema.md, "Migrations"):
#   1. takes CLICKHOUSE_HOST only as the seed for the server list in system.clusters, waits for
#      every listed server, and checks that each one lists the same servers;
#   2. reads the records ONCE, from every server by name, before anything is applied: a file is
#      applied if it is recorded on any server of any shard. A server that does not answer, or whose
#      answer cannot be read, stops the run (never read as "no records");
#   3. repairs by adding: each version of the union is written to every shard that lacks it;
#   4. stops (exit 3) if 0001 is applied and a listed server has no sanzu.flows_local: a new shard
#      gets its tables from whoever adds the server, never from old migrations;
#   5. per file: records `started:<file>` on one server of every shard, runs the file on ONE fixed
#      server (every statement is ON CLUSTER, in distributed_ddl_output_mode=throw), then records the
#      file on one server of every shard. A file that is started and not applied is reported and run
#      again by the next run;
#   6. at the end of every run (also when nothing was applied) compares the schema of every server
#      with the fixed one: exit 4 on a missing table or view, another engine, sorting key, columns or
#      view SELECT, or (when 0216 is applied) deduplication windows other than 0216's; other
#      differences only warn.
# Exit codes: 1 any error, 3 a server without the tables, 4 schema differs.
set -eu
LC_ALL=C
export LC_ALL

CLICKHOUSE_HOST="${CLICKHOUSE_HOST:-clickhouse-01}"
CLICKHOUSE_PORT="${CLICKHOUSE_PORT:-9000}"
CLICKHOUSE_USER="${CLICKHOUSE_USER:-default}"
CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-}"
export CLICKHOUSE_PASSWORD
MIGRATIONS_DIR="${MIGRATIONS_DIR:-/migrations}"
CLUSTER="${CLUSTER:-sanzu}"
WAIT_TIMEOUT="${WAIT_TIMEOUT:-180}"
TAB=$(printf '\t')

log() { echo "migrate: $*"; }
warn() { echo "migrate: WARNING: $*"; }
die() { echo "migrate: ERROR: $*" >&2; exit 1; }

# Every exit-4 line ends with what to do. Never "run an old migration file again": ON CLUSTER would change
# the servers that are right.
REPAIR_HINT="Repair: on a server that is right run SHOW CREATE TABLE for it (or look at its columns), and run the matching CREATE or ALTER on the server that differs; do not run an old migration file again."
T=$(mktemp -d) || die "cannot create a temporary directory"
trap 'rm -rf "$T"' EXIT

# ch HOST PORT [client args...]. DDL ON CLUSTER must fail the statement when a server fails it, so
# the mode is passed here and does not depend on a server setting.
ch() {
    _h="$1"; _p="$2"; shift 2
    # The password reaches clickhouse-client through the environment (CLICKHOUSE_PASSWORD, exported
    # above), never a command line.
    clickhouse-client --host "$_h" --port "$_p" --user "$CLICKHOUSE_USER" \
        --distributed_ddl_output_mode=throw "$@"
}
# q SQL: through CLICKHOUSE_HOST (a Service may answer from any shard: only for what is the same
# everywhere).
q() { ch "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT" --query "$1"; }
# chq HOST PORT SQL: one direct query that reads no stdin (safe inside `while read` loops).
chq() { ch "$1" "$2" --format TabSeparated --query "$3" </dev/null; }

# wait_for DESCRIPTION COMMAND...
wait_for() {
    _what="$1"; shift
    _start=$(date +%s)
    until "$@" >/dev/null 2>&1; do
        if [ $(( $(date +%s) - _start )) -ge "$WAIT_TIMEOUT" ]; then
            die "timed out after ${WAIT_TIMEOUT}s waiting for $_what"
        fi
        sleep 2
    done
}

# servers_of HOST PORT: "shard host port" for every server the cluster lists on that server.
servers_of() {
    chq "$1" "$2" "SELECT DISTINCT shard_num, host_name, port FROM system.clusters WHERE cluster = '$CLUSTER' ORDER BY shard_num, host_name"
}

wait_servers() {
    while read -r _s _h _p; do
        wait_for "replica $_h:$_p (shard $_s)" chq "$_h" "$_p" "SELECT 1"
    done < "$T/servers"
}

check_same_lists() {
    while read -r _s _h _p; do
        servers_of "$_h" "$_p" > "$T/list.cur" || die "cannot read the cluster '$CLUSTER' on $_h:$_p"
        if ! cmp -s "$T/servers" "$T/list.cur"; then
            die "$_h:$_p lists other servers for cluster '$CLUSTER' than $CLICKHOUSE_HOST does (here: $(tr '\t\n' ': ' < "$T/list.cur"); seed: $(tr '\t\n' ': ' < "$T/servers")). Wait until the cluster definition is the same everywhere, then run again."
        fi
    done < "$T/servers"
}

# One read of the records of every server, directly. The answer starts with a row 'end' that holds
# the number of rows, so a cut answer is not taken for fewer records.
# (ORDER BY outside the union: inside it would sort the last SELECT only; the parser does not rely on the order.)
READ_SQL="SELECT * FROM (SELECT 'end' AS k, toString(count()) AS a, '' AS b FROM sanzu.schema_migrations UNION ALL SELECT 'row', version, toString(applied_at) FROM sanzu.schema_migrations) ORDER BY k, a, b"
read_records() {
    _i=0
    while read -r _s _h _p; do
        _i=$((_i + 1))
        chq "$_h" "$_p" "$READ_SQL" > "$T/raw.$_i" || die "cannot read sanzu.schema_migrations on $_h:$_p (shard $_s): nothing was applied or recorded"      # rule:read-answer
        awk -F'\t' '
            NF == 3 && $1 == "end" && $2 ~ /^[0-9]+$/ { ends++; want = $2; next }
            { if (NF != 3 || $1 != "row" || $2 !~ /^(started:)?[A-Za-z0-9_.-]+$/ ||
                 $3 !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]$/) { bad = "unreadable row " NR; next }
              n++; print $2 "\t" $3 }
            END { if (NR == 0) bad = "empty answer"; if (!bad && ends != 1) bad = "no row count (cut answer?)"; if (!bad && n != want) bad = "got " n " rows, expected " want;
                  if (bad) { print bad > "/dev/stderr"; exit 1 } }
        ' "$T/raw.$_i" > "$T/rec.$_i" || die "the records of $_h:$_p (shard $_s) cannot be read (see above): nothing was applied or recorded"
    done < "$T/servers"
}

# snapshot DIR: sanzu tables and columns of every server, one read each.
snapshot() {
    mkdir -p "$1"
    _i=0
    while read -r _s _h _p; do
        _i=$((_i + 1))
        chq "$_h" "$_p" "SELECT name, engine, sorting_key, engine_full, as_select, create_table_query FROM system.tables WHERE database = 'sanzu' AND NOT startsWith(name, '.') ORDER BY name" > "$1/t.$_i" \
            || die "cannot read system.tables on $_h:$_p (shard $_s)"
        chq "$_h" "$_p" "SELECT table, name, type FROM system.columns WHERE database = 'sanzu' AND NOT startsWith(table, '.') ORDER BY table, name" > "$1/c.$_i" \
            || die "cannot read system.columns on $_h:$_p (shard $_s)"
    done < "$T/servers"
}

check_new_shards() {
    grep -Fxq 0001_flows.sql "$T/applied.names" || return 0
    snapshot "$T/s0"
    _i=0; _missing=""
    while read -r _s _h _p; do
        _i=$((_i + 1))
        cut -f1 "$T/s0/t.$_i" | grep -Fxq flows_local || _missing="$_missing $_h:$_p(shard $_s)"
    done < "$T/servers"
    if [ -n "$_missing" ]; then
        echo "migrate: ERROR: 0001_flows.sql is applied, but these servers have no sanzu.flows_local:$_missing" >&2
        echo "migrate: Nothing was run and nothing was recorded. Old migrations are never replayed on a new server (ON CLUSTER would change the shards that are right): create the tables on it from a server that has them (on Kubernetes the Altinity operator copies the schema when it creates the server; otherwise copy the CREATE statements of every sanzu table), then run again. The records reach the new shard on that run." >&2
        exit 3
    fi
}

shards() { awk '!seen[$1]++ { print $1 }' "$T/servers"; }

repair_records() {
    for _s in $(shards); do
        grep -v '^started:' "$T/shard.$_s.rows" | cut -f1 | sort -u > "$T/have"
        comm -23 "$T/applied.names" "$T/have" > "$T/missing"
        [ -s "$T/missing" ] || continue
        read -r _h _p <<EOF
$(awk -v s="$_s" '$1 == s { print $2, $3; exit }' "$T/servers")
EOF
        _vals=$(awk -F'\t' -v q="'" 'NR == FNR { m[$1] = 1; next } ($1 in m) { printf "%s(%s%s%s, toDateTime(%s%s%s))", sep, q, $1, q, q, $2, q; sep = ", " }' "$T/missing" "$T/applied.tsv")
        log "shard $_s lacks $(wc -l < "$T/missing" | tr -d ' ') of $(wc -l < "$T/applied.names" | tr -d ' ') records, recording them on $_h:$_p: $(tr '\n' ' ' < "$T/missing")"
        chq "$_h" "$_p" "INSERT INTO sanzu.schema_migrations (version, applied_at) SETTINGS insert_deduplicate = 0 VALUES $_vals" >/dev/null \
            || die "cannot repair the records of shard $_s on $_h:$_p (nothing is deleted, nothing was run); run again"
    done
}

# record_all VERSION: on one server of every shard; RECORD_FAILED names the shards that failed.
record_all() {
    RECORD_FAILED=""; RECORD_OK=0
    while read -r _s _h _p; do
        if chq "$_h" "$_p" "INSERT INTO sanzu.schema_migrations (version, applied_at) VALUES ('$1', now())" >/dev/null 2>"$T/recerr"; then
            RECORD_OK=$((RECORD_OK + 1))
        else
            RECORD_FAILED="$RECORD_FAILED shard $_s ($_h:$_p: $(head -c 200 "$T/recerr" | tr '\n' ' '))"
        fi
    done < "$T/recsrv"
    [ -z "$RECORD_FAILED" ]
}

report_started() {
    grep '^started:' "$T/all.rows" | sed 's/^started://' | sort -t "$TAB" -k1,1 -k2,2 \
        | awk -F'\t' '{ t[$1] = $2 } END { for (f in t) print f "\t" t[f] }' | sort > "$T/started.tsv" || true
    [ -s "$T/started.tsv" ] || return 0
    while IFS="$TAB" read -r _f _t; do
        grep -Fxq -- "$_f" "$T/applied.names" && continue
        warn "$_f was started at $_t and never recorded as applied (a run stopped in it, or it is still running); it runs again now"
    done < "$T/started.tsv"
}

# The deduplication windows 0216 sets: the tables and values are read from that file.
dedup_spec() {
    : > "$T/dedup.spec"
    _f=$(ls "$MIGRATIONS_DIR" | grep -E '^0216_.*\.sql$' | head -1 || true)
    [ -n "$_f" ] || return 0
    echo "$_f" > "$T/dedup.file"
    sed 's/--.*//' "$MIGRATIONS_DIR/$_f" | awk 'BEGIN { RS = ";" }
        match($0, /sanzu\.[A-Za-z0-9_]+/) {
            t = substr($0, RSTART + 6, RLENGTH - 6)
            if (match($0, /replicated_deduplication_window[ ]*=[ ]*[0-9]+/)) { w = substr($0, RSTART, RLENGTH); sub(/.*=[ ]*/, "", w) } else next
            if (match($0, /replicated_deduplication_window_seconds[ ]*=[ ]*[0-9]+/)) { s = substr($0, RSTART, RLENGTH); sub(/.*=[ ]*/, "", s) } else next
            print t "\t" w "\t" s }' > "$T/dedup.spec"
}

# The check at the end of every run: every server against the fixed one (the first listed).
schema_check() {
    snapshot "$T/s1"
    : > "$T/fail"; : > "$T/warn"
    cat "$MIGRATIONS_DIR"/*.sql 2>/dev/null | sed 's/--.*//' > "$T/all.sql" || true
    _i=0
    while read -r _s _h _p; do
        _i=$((_i + 1))
        [ "$_i" -gt 1 ] || continue
        _where="$_h:$_p (shard $_s)"
        cut -f1 "$T/s1/t.1" > "$T/n1"; cut -f1 "$T/s1/t.$_i" > "$T/n2"
        for _t in $(comm -23 "$T/n1" "$T/n2"); do
            _pres="$F_HOST:$F_PORT"; _lack="$_where"; schema_gap "$_t"
        done
        for _t in $(comm -13 "$T/n1" "$T/n2"); do
            _pres="$_where"; _lack="$F_HOST:$F_PORT (shard $F_SHARD)"; schema_gap "$_t"
        done
        awk -F'\t' -v hint="$REPAIR_HINT" -v here="$F_HOST:$F_PORT" -v there="$_where" -v t1="$T/s1/t.1" -v t2="$T/s1/t.$_i" -v k1="$T/s1/c.1" -v k2="$T/s1/c.$_i" '
            function norm(s) { gsub(/Replicated[A-Za-z]*MergeTree\([^)]*\)/, "REPLICATED_ENGINE", s); return s }
            function fail(t, m) { print "sanzu." t ": " m " (" here " against " there "). " hint > "/dev/stderr"; bad[t] = 1; nf++ }
            FILENAME == t1 { n1[$1] = 1; e1[$1] = $2; o1[$1] = $3; a1[$1] = $5; c1[$1] = norm($6) }
            FILENAME == t2 { n2[$1] = 1; e2[$1] = $2; o2[$1] = $3; a2[$1] = $5; c2[$1] = norm($6) }
            FILENAME == k1 { ck1[$1 SUBSEP $2] = $3 }
            FILENAME == k2 { ck2[$1 SUBSEP $2] = $3 }
            END {
                for (t in n1) if (t in n2) {
                    if (e1[t] != e2[t]) fail(t, "engine " e1[t] " against " e2[t])
                    if (o1[t] != o2[t]) fail(t, "sorting key (" o1[t] ") against (" o2[t] ")")
                    if (a1[t] != a2[t]) fail(t, "the SELECT of the view differs")
                }
                for (k in ck1) { split(k, p, SUBSEP); if (!(p[1] in n2)) continue
                    if (!(k in ck2)) fail(p[1], "column " p[2] " missing there")
                    else if (ck1[k] != ck2[k]) fail(p[1], "column " p[2] " is " ck1[k] " here, " ck2[k] " there") }
                for (k in ck2) { split(k, p, SUBSEP); if (!(p[1] in n1)) continue
                    if (!(k in ck1)) fail(p[1], "column " p[2] " missing here") }
                for (t in n1) if ((t in n2) && !(t in bad) && c1[t] != c2[t])
                    print "sanzu." t ": CREATE statement differs between " here " and " there " (a TTL or another setting changed by hand?)" >> "'"$T/warn"'"
            }' "$T/s1/t.1" "$T/s1/t.$_i" "$T/s1/c.1" "$T/s1/c.$_i" 2>> "$T/fail"
    done < "$T/servers"
    # Deduplication windows, when 0216 is applied. The sink accepts one equal pair on all six tables of
    # every server, with the window at least 0216's and the seconds at least 0216's (an operator may
    # have raised both). Anything else fails, and the ALTER printed uses the highest values found.
    if [ -s "$T/dedup.spec" ] && grep -Fxq -- "$(cat "$T/dedup.file")" "$T/applied.names"; then
        : > "$T/dedup.all"
        _i=0
        while read -r _s _h _p; do
            _i=$((_i + 1))
            awk -F'\t' -v where="$_h:$_p (shard $_s)" '
                function num(s, key,   v) { if (!match(s, key " = [0-9]+")) return "unset"; v = substr(s, RSTART, RLENGTH); sub(/.* = /, "", v); return v }
                NR == FNR { want[$1] = 1; next }
                ($1 in want) { print where "\t" $1 "\t" num($4, "replicated_deduplication_window") "\t" num($4, "replicated_deduplication_window_seconds") }
            ' "$T/dedup.spec" "$T/s1/t.$_i" >> "$T/dedup.all"
        done < "$T/servers"
        awk -F'\t' -v cluster="$CLUSTER" -v hint="$REPAIR_HINT" '
            NR == FNR { sw[$1] = $2; ss[$1] = $3; if ($2 + 0 > hw) hw = $2 + 0; if ($3 + 0 > hs) hs = $3 + 0; next }
            { n++; h[n] = $1; t[n] = $2; w[n] = $3; s[n] = $4
              if ($3 ~ /^[0-9]+$/ && $3 + 0 > hw) hw = $3 + 0
              if ($4 ~ /^[0-9]+$/ && $4 + 0 > hs) hs = $4 + 0 }
            END { for (i = 1; i <= n; i++) {
                    if (w[i] !~ /^[0-9]+$/ || s[i] !~ /^[0-9]+$/ || w[i] + 0 != hw || s[i] + 0 != hs || w[i] + 0 < sw[t[i]] + 0 || s[i] + 0 < ss[t[i]] + 0) {
                        print "sanzu." t[i] " on " h[i] ": replicated_deduplication_window " w[i] ", seconds " s[i] "; all six tables on every server must hold the same pair, at least " sw[t[i]] " / " ss[t[i]] " (highest found: " hw " / " hs ")" > "/dev/stderr"
                        alter[t[i]] = 1 } }
                  for (x in alter)
                    print "sanzu." x ": repair with: ALTER TABLE sanzu." x " ON CLUSTER '"'"'" cluster "'"'"' MODIFY SETTING replicated_deduplication_window = " hw ", replicated_deduplication_window_seconds = " hs ";" > "/dev/stderr" }
        ' "$T/dedup.spec" "$T/dedup.all" 2>> "$T/fail"
    fi
    [ ! -s "$T/warn" ] || while IFS= read -r _l; do warn "$_l"; done < "$T/warn"
    if [ -s "$T/fail" ]; then
        sort -u "$T/fail" | sed 's/^/migrate: SCHEMA: /' >&2
        echo "migrate: ERROR: the schema differs between servers ($(sort -u "$T/fail" | wc -l | tr -d ' ') differences, listed above). Migrations may still have been applied and recorded; fix the schema, then run again." >&2
        exit 4
    fi
}

# schema_gap TABLE: a table on _pres and not on _lack; a failure unless no migration creates it.
schema_gap() {
    if [ "$1" = schema_migrations ] || grep -Eiq "CREATE[A-Za-z ]* sanzu\.$1([^A-Za-z0-9_]|\$)" "$T/all.sql"; then
        echo "sanzu.$1 exists on $_pres and is missing on $_lack. $REPAIR_HINT" >> "$T/fail"
    else
        echo "sanzu.$1 exists on $_pres, not on $_lack, and no migration creates it" >> "$T/warn"
    fi
}

# ---------------------------------------------------------------------------------------------
[ -d "$MIGRATIONS_DIR" ] || die "MIGRATIONS_DIR $MIGRATIONS_DIR is not a directory"
wait_for "$CLICKHOUSE_HOST:$CLICKHOUSE_PORT" q "SELECT 1"
wait_for "Keeper" q "SELECT count() FROM system.zookeeper WHERE path = '/'"

servers_of "$CLICKHOUSE_HOST" "$CLICKHOUSE_PORT" > "$T/servers" || die "cannot list cluster '$CLUSTER' on $CLICKHOUSE_HOST"
[ -s "$T/servers" ] || die "cluster '$CLUSTER' not found on $CLICKHOUSE_HOST"
awk -F'\t' 'NF != 3 || $1 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ { exit 1 }' "$T/servers" || die "cannot read the server list of cluster '$CLUSTER'"
# The migration files say ON CLUSTER '{cluster}': a macro that differs from CLUSTER would put the
# tables on another cluster than the one waited for here.
macro=$(q "SELECT substitution FROM system.macros WHERE macro = 'cluster'")
[ "$macro" = "$CLUSTER" ] || die "macro {cluster} is '$macro' on $CLICKHOUSE_HOST, want CLUSTER '$CLUSTER'"
wait_servers            # rule:wait-each
check_same_lists       # rule:same-lists
read -r F_SHARD F_HOST F_PORT < "$T/servers"
awk '!seen[$1]++' "$T/servers" > "$T/recsrv"
log "cluster '$CLUSTER': $(wc -l < "$T/servers" | tr -d ' ') servers in $(wc -l < "$T/recsrv" | tr -d ' ') shards; statements run on $F_HOST:$F_PORT"
fch() { ch "$F_HOST" "$F_PORT" "$@"; }

fch --query "CREATE DATABASE IF NOT EXISTS sanzu ON CLUSTER '$CLUSTER'" >/dev/null \
    || die "creating database sanzu"
fch --query "CREATE TABLE IF NOT EXISTS sanzu.schema_migrations ON CLUSTER '$CLUSTER'
   (version String, applied_at DateTime)
   ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
   ORDER BY version" >/dev/null \
    || die "creating sanzu.schema_migrations"

read_records
: > "$T/all.rows"
cat "$T"/rec.* > "$T/all.rows"       # rule:union
for _s in $(shards); do : > "$T/shard.$_s.rows"; done
_i=0
while read -r _s _h _p; do _i=$((_i + 1)); cat "$T/rec.$_i" >> "$T/shard.$_s.rows"; done < "$T/servers"
grep -v '^started:' "$T/all.rows" | sort -t "$TAB" -k1,1 -k2,2 | awk -F'\t' '!seen[$1]++' > "$T/applied.tsv" || true
cut -f1 "$T/applied.tsv" > "$T/applied.names"

check_new_shards        # rule:new-shard
repair_records
report_started
dedup_spec

ls "$MIGRATIONS_DIR" | grep -E '^[0-9]{4}_.*\.sql$' | sort > "$T/files" || true
[ -s "$T/files" ] || die "no migration files (NNNN_*.sql) in $MIGRATIONS_DIR"
nfiles=$(wc -l < "$T/files" | tr -d ' ')
applied=0
skipped=0
# Numeric order: the NNNN prefix is zero-padded, so a plain sort works.
while read -r f; do
    if grep -Fxq -- "$f" "$T/applied.names"; then
        skipped=$((skipped + 1))
        continue
    fi
    log "applying $f"
    record_all "started:$f" || die "cannot record started:$f on$RECORD_FAILED: $f was not run"       # rule:started
    if ! out=$(fch --multiquery < "$MIGRATIONS_DIR/$f" 2>&1); then
        echo "$out" >&2
        die "migration $f failed (it is recorded as started; the next run reports it and runs it again)"
    fi
    if ! record_all "$f"; then
        if [ "$RECORD_OK" -gt 0 ]; then
            die "$f ran, but could not be recorded on$RECORD_FAILED. It is recorded on $RECORD_OK other shard(s): the next run repairs the records and does not run it again"
        fi
        die "$f ran, but could not be recorded on any shard:$RECORD_FAILED. Only started:$f exists, so the next run reports it and runs it again"
    fi
    echo "$f" >> "$T/applied.names"
    applied=$((applied + 1))
done < "$T/files"

[ $((applied + skipped)) -eq "$nfiles" ] || die "$applied applied + $skipped already applied is not the $nfiles files of $MIGRATIONS_DIR: the loop stopped early"
log "done: $applied applied, $skipped already applied"
if [ "$applied" -gt 0 ]; then
    log "note: a mutation a migration started (for example MATERIALIZE in 0203, 0212) may still be running on the servers; it is not waited for"
fi
schema_check            # rule:schema-check
log "schema: every server matches $F_HOST:$F_PORT"
