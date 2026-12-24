# Sourced by tests/helm_kind.sh (after the cluster, images, operators and S3 phases) instead of its
# own phases, when one of these is set:
#   SANZU_KIND_FROM=<git ref>  install that ref's chart, put data in, then upgrade to this tree by
#                              running the Helm steps of docs/upgrade-0.2.0.md (upgrade_block), as written
#   SANZU_KIND_COLD=1          fresh install of this tree with clickhouse.coldStorage.enabled=true
# After the upgrade SANZU_KIND_FROM also checks the sink's schema on every replica (sink_checks: sanzu_unit UInt64,
# prov_units built and prov_bm gone, the six deduplication windows, raise_generation.sh --check = generation 0).
# Both then check: nothing lost in raw and the rollups on either replica, ClickHouse's directories are
# volume mounts, parts move to disk `cold` and back, everything survives deleting the replica pods,
# and both Grafana datasources work.
# Uses helm_kind.sh's helpers (k, chq, wait_for, phase, die, SUMMARY, ...). Correctness only.

SEED_EXPORTER=::ffff:192.0.2.88
LATE_EXPORTER=::ffff:192.0.2.89
DURING_EXPORTER=::ffff:192.0.2.78
TABLES="flows flows_1m flows_5m flows_1h"
note() { log "$*"; SUMMARY+=("$*"); }

# producer NAME SAMPLER_B64: the marker producer under its own name and exporter address.
producer() {
    mkdir -p "$work/$1"
    sed "s/wAACTQ==/$2/" tests/helm/kind/marker-producer.yaml > "$work/$1/marker-producer.yaml"
    k create configmap "$1" --from-file="$work/$1/marker-producer.yaml" \
        --from-file=connect/tests/fixtures/flow_v4.json --from-file=connect/proto/flow.proto >/dev/null
    sed "s/name: e2e-producer\$/name: $1/; s/configMap: {name: e2e-producer}/configMap: {name: $1}/" \
        tests/helm/kind/producer.yaml | k apply -f - >/dev/null
    k wait "pod/$1" --for=condition=Ready --timeout=10m >/dev/null
    wait_for "first acked marker of $1" 600 acked_some "$1"
}
acked_some() { [ "$(k logs "$1" | grep -c '^ACK ')" -gt 0 ]; }
phase_of() { k get pod "$1" -o jsonpath='{.status.phase}'; }
producer_ended() { case "$(phase_of "$1")" in Succeeded|Failed) ;; *) return 1 ;; esac; }
producer_stop() {
    k exec "$1" -- sh -c 'kill -TERM 1'
    wait_for "$1 exit" 600 producer_ended "$1"
    k logs "$1" | awk '$1 == "ACK" { print $2 }' | sort -u > "$work/$1.acked"
}
# all_stored NAME EXPORTER: every acked marker id is in sanzu.flows.
all_stored() {
    chq "SELECT DISTINCT IPv4StringToNum(replaceOne(IPv6NumToString(src_addr), '::ffff:', '')) - 167772160
         FROM sanzu.flows WHERE exporter_address = toIPv6('$2')" | sort -u > "$work/$1.stored" || return 1
    [ -z "$(comm -23 "$work/$1.acked" "$work/$1.stored")" ]
}
stable_count() {
    local a b
    a=$(chq "SELECT count() FROM sanzu.flows"); sleep 20; b=$(chq "SELECT count() FROM sanzu.flows")
    [ "$a" = "$b" ]
}
# seed EXPORTER AGE_DAYS ROWS: rows with an old time_received (age 0 = one hour old).
seed() {
    local when="now() - INTERVAL $2 DAY"
    [ "$2" != 0 ] || when="now() - INTERVAL 1 HOUR"
    chq "INSERT INTO sanzu.flows (time_received, exporter_address, bytes, packets)
         SETTINGS distributed_foreground_insert = 1
         SELECT $when, toIPv6('$1'), 1000 + number, 1 + number % 7 FROM numbers($3)"
}

# snapshot EXPORTERS: per replica, table and exporter: flows, bytes, packets of the _local tables.
snapshot() {
    local p t n
    for p in $(chi_pods); do
        for t in $TABLES; do
            n="sum(flow_count)"; [ "$t" != flows ] || n="count()"
            chq "$p" "SELECT '$p', '$t', toString(exporter_address), $n, sum(bytes), sum(packets)
                      FROM sanzu.${t}_local WHERE exporter_address IN ($1)
                      GROUP BY exporter_address ORDER BY exporter_address"
        done
    done
}
# consistent FILE: for every exporter, all replicas and all four tables report the same totals.
consistent() {
    awk -F'\t' -v want="$((4 * $(chi_pods | wc -l)))" '
        { n[$3]++; v = $4 " " $5 " " $6; if (($3 in first) && first[$3] != v) bad = bad " " $1 "/" $2 "/" $3
          if (!($3 in first)) first[$3] = v }
        END { for (e in n) if (n[e] != want) bad = bad " " e ":" n[e] "-of-" want
              if (!NR || bad != "") { print "inconsistent:" bad; exit 1 } }' "$1"
}
totals() { awk -F'\t' '$2 == "flows" && !seen[$3]++ { printf "%s %s flows %s bytes; ", $3, $4, $5 }' "$1"; }
# same BEFORE_FILE EXPORTERS LABEL: the totals are exactly what they were.
same() {
    local f="$work/snap.now"
    snapshot "$2" > "$f"
    # pod names are stable (StatefulSet), so the files compare line by line
    diff <(sort "$1") <(sort "$f") >&2 || die "$3: row totals changed"
    note "$3: raw and rollup totals unchanged on every replica"
}

mounts_of() { k exec "$1" -c clickhouse -- awk '$2 ~ /^\/var\/lib\/clickhouse(-cold)?$/ { print $2 }' /proc/mounts | sort | tr '\n' ' '; }
pvc_ids() { k get pvc -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid}{"\n"}{end}' | grep chi- | sort; }

# pod_replaced NAME OLD_UID: a pod of that name with another UID exists and is Ready.
pod_replaced() {
    local u
    u=$(k get pod "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null) || return 1
    [ -n "$u" ] && [ "$u" != "$2" ] && pods_ready "$1"
}
delete_pods() {  # delete_pods POD...: delete together, wait for replacements.
    local p; declare -A uid=()
    for p in "$@"; do uid[$p]=$(k get pod "$p" -o jsonpath='{.metadata.uid}'); done
    k delete pod "$@" --wait=false >/dev/null
    for p in "$@"; do wait_for "$p replaced and Ready" 900 pod_replaced "$p" "${uid[$p]}"; done
    wait_for "CHI Completed" 900 chi_completed
    wait_for "ClickHouse replicas writable" 600 ch_replicas_healthy
}

parts_on() { chq "$1" "SELECT count() FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active AND disk_name = '$2'"; }
move_all() {  # move_all POD VOLUME [PARTITION_ID...]
    local pod=$1 vol=$2 id; shift 2
    for id in "$@"; do
        # a part that is being merged or moved by the background mover is refused for a moment
        try_for 120 move_one "$pod" "$vol" "$id" || { cat "$work/move.err" >&2; die "$pod: MOVE $id TO $vol"; }
    done
}
move_one() {
    chq "$1" "ALTER TABLE sanzu.flows_local MOVE PARTITION ID '$3' TO VOLUME '$2'" 2>"$work/move.err" ||
        grep -q "already on" "$work/move.err"
}

storage_checks() {  # storage_checks EXPORTERS
    local exporters=$1 p ids old snap="$work/snap.before-move" files
    phase "cold disk"
    for p in $(chi_pods); do
        [ "$(mounts_of "$p")" = "/var/lib/clickhouse /var/lib/clickhouse-cold " ] ||
            die "$p: ClickHouse directories are not volume mounts: $(mounts_of "$p")"
        [ "$(chq "$p" "SELECT storage_policy FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local'")" = sanzu_tiered ] ||
            die "$p: flows_local is not on sanzu_tiered"
        note "$p mounts: $(k exec "$p" -c clickhouse -- sh -c 'awk "\$2 ~ /^\/var\/lib\/clickhouse/ {print \$2, \$1, \$3}" /proc/mounts; stat -c "%n %u:%g %a" /var/lib/clickhouse /var/lib/clickhouse-cold; id' | tr '\n' ';')"
    done
    snapshot "$exporters" > "$snap"
    consistent "$snap" || { cat "$snap" >&2; die "before the moves"; }
    for p in $(chi_pods); do
        ids=$(chq "$p" "SELECT DISTINCT partition_id FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active ORDER BY 1")
        # shellcheck disable=SC2086
        move_all "$p" cold $ids
        [ "$(parts_on "$p" default)" = 0 ] && [ "$(parts_on "$p" cold)" -gt 0 ] || die "$p: parts did not move to cold"
        files=$(k exec "$p" -c clickhouse -- sh -c 'find /var/lib/clickhouse-cold -name checksums.txt | wc -l')
        [ "$files" -gt 0 ] || die "$p: no part files under /var/lib/clickhouse-cold"
        note "$p: $(parts_on "$p" cold) active raw parts on cold ($files part directories under /var/lib/clickhouse-cold)"
    done
    same "$snap" "$exporters" "all raw parts on cold"
    # one replica's parts go back; the other's stay on cold across the restarts below
    p=$(chi_pods | sed -n 1p)
    ids=$(chq "$p" "SELECT DISTINCT partition_id FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active")
    # shellcheck disable=SC2086
    move_all "$p" default $ids
    [ "$(parts_on "$p" default)" -gt 0 ] || die "$p: parts did not move back to default"
    same "$snap" "$exporters" "$p parts moved back to the data disk"

    phase "pod restarts"
    old=$(pvc_ids)
    delete_pods "$(chi_pods | sed -n 2p)"
    same "$snap" "$exporters" "after deleting one replica pod (parts on cold)"
    # Both at once: with no surviving replica to copy from, the rows can only come from the volumes.
    # shellcheck disable=SC2046
    delete_pods $(chi_pods)
    same "$snap" "$exporters" "after deleting both replica pods at once"
    [ "$old" = "$(pvc_ids)" ] || die "PVCs changed across the restarts"
    [ "$(parts_on "$(chi_pods | sed -n 2p)" cold)" -gt 0 ] || die "no part left on cold after the restarts"
}

grafana_checks() {
    local graf uid user
    phase "grafana datasources"
    graf=$(k get deploy -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=grafana" -o name | sed -n 1p)
    k rollout status "$graf" --timeout=15m >/dev/null || die "$graf not Ready"
    gapi() {
        k exec -i "$graf" -- sh -c 'curl -sS -m 60 -u "$GF_SECURITY_ADMIN_USER:$GF_SECURITY_ADMIN_PASSWORD" \
            -H "Content-Type: application/json" -X "$1" "http://localhost:3000$2" ${3:+--data-binary @-}' \
            sh "$1" "$2" "${3:-}" <<<"${3:-}"
    }
    ds_ok() { gapi GET "/api/datasources/uid/$1/health" | grep -q '"status":"OK"'; }
    for uid in clickhouse:grafana clickhouse-forensics:grafana_forensics; do
        user=${uid#*:} uid=${uid%:*}
        try_for 600 ds_ok "$uid" || die "datasource $uid unhealthy: $(gapi GET "/api/datasources/uid/$uid/health")"
        gapi POST /api/ds/query "{\"from\":\"now-1h\",\"to\":\"now\",\"queries\":[{\"refId\":\"A\",\"datasource\":{\"type\":\"grafana-clickhouse-datasource\",\"uid\":\"$uid\"},\"editorType\":\"sql\",\"queryType\":\"table\",\"format\":1,\"rawSql\":\"SELECT currentUser(), toString(count()) FROM sanzu.flows\"}]}" > "$work/g.json"
        python3 -I -c 'import json,sys; v=json.load(open(sys.argv[1]))["results"]["A"]["frames"][0]["data"]["values"]; assert v[0][0]==sys.argv[2] and int(v[1][0])>0, v; print(v[1][0])' \
            "$work/g.json" "$user" > "$work/g.count" || { cat "$work/g.json" >&2; die "query through datasource $uid as $user failed"; }
        note "grafana datasource $uid: healthy, currentUser() = $user, count() = $(cat "$work/g.count")"
    done
}

migrations_recorded() {
    local want got
    want=$(cd clickhouse/migrations && ls [0-9]*.sql | sort)
    # rows "started:<version>" (a migration that was begun) are not applied versions
    got=$(chq "SELECT version FROM sanzu.schema_migrations WHERE version NOT LIKE 'started:%' GROUP BY version ORDER BY version")
    [ "$want" = "$got" ] || die "sanzu.schema_migrations differs from clickhouse/migrations: $(diff <(echo "$want") <(echo "$got"))"
    for p in $(chi_pods); do
        [ "$(chq "$p" "SELECT version FROM sanzu.schema_migrations WHERE version NOT LIKE 'started:%' GROUP BY version ORDER BY version")" = "$got" ] ||
            die "$p: applied migration versions differ from the other replicas"
    done
    note "schema_migrations: every replica lists the same applied versions"
    note "schema_migrations: all $(wc -l <<<"$got") files recorded, among them $(grep -E '^021[34]' <<<"$got" | tr '\n' ' ')"
}

# upgrade_block: the commands of docs/upgrade-0.2.0.md, section "Helm", that upgrade a release, in order:
# step 1 (variables and functions; the checkout is this tree, so not its git lines), from step 3 only the
# line that writes values.yaml, then steps 5 to 8. Not step 2 (image build), 4 (render check) or 9.
guide_step() {  # guide_step N: the sh blocks of "### N." under "## Helm"
    awk -v n="$1" '/^## / { h = ($0 == "## Helm") } /^### / { s = h && index($0, "### " n ". ") == 1 }
        b && /^```$/ { b = 0 } b { print } s && /^```sh$/ { b = 1 }' docs/upgrade-0.2.0.md
}
upgrade_block() {
    local n
    guide_step 1 | grep -Ev '^git (fetch|checkout)' || return 1
    guide_step 3 | grep -E '^\[ -f values\.yaml \] \|\| helm get values ' || return 1
    for n in 5 6 7 8; do guide_step "$n" | grep . || return 1; done
}

# --- sink schema checks begin (tests/k8s/selftest.py extracts this block between the two marker lines)
# After the upgrade from a 0.1.1 chart (SANZU_KIND_FROM): what migrations 0215 to 0219 must have left on every
# replica. Skipped, with a message, when migration 0216 is not in this tree (an older base without the sink).
SINK_MIGRATION=clickhouse/migrations/0216_dedup_windows.sql
SINK_LOCALS="'flows_local', 'flows_1m_local', 'flows_5m_local', 'flows_1h_local', 'flows_distinct_5m_local', 'flows_distinct_1h_local'"
mutations_done() {
    [ "$(chq "$1" "SELECT count() FROM system.mutations WHERE database = 'sanzu' AND table = 'flows_local' AND NOT is_done")" = 0 ]
}
parts_without_units() {  # active parts of flows_local that have no prov_units projection part
    chq "$1" "SELECT count() FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active AND rows > 0
              AND name NOT IN (SELECT parent_name FROM system.projection_parts
                               WHERE database = 'sanzu' AND table = 'flows_local' AND name = 'prov_units' AND active)"
}
units_everywhere() { [ "$(parts_without_units "$1")" = 0 ]; }
sink_checks() {
    local p got n out rc
    if [ ! -e "$SINK_MIGRATION" ]; then
        note "sink schema checks skipped: migration 0216 is not in this tree"
        return 0
    fi
    phase "sink schema after the upgrade (0215-0219)"
    n=$(chi_pods | wc -l)
    for p in $(chi_pods); do
        got=$(chq "$p" "SELECT concat(table, ':', type) FROM system.columns
                        WHERE database = 'sanzu' AND table IN ('flows', 'flows_local') AND name = 'sanzu_unit' ORDER BY table" | tr '\n' ' ')
        [ "$got" = "flows:UInt64 flows_local:UInt64 " ] || die "$p: sanzu_unit is not UInt64 on flows and flows_local: '$got'"
        got=$(chq "$p" "SELECT position(create_table_query, 'PROJECTION prov_units') > 0, position(create_table_query, 'PROJECTION prov_bm') > 0
                        FROM system.tables WHERE database = 'sanzu' AND name = 'flows_local'")
        [ "$got" = $'1\t0' ] || die "$p: flows_local must have the projection prov_units and not prov_bm (prov_units, prov_bm = '$got')"
        wait_for "$p: no unfinished mutation on flows_local" 900 mutations_done "$p"
        wait_for "$p: every active part of flows_local has prov_units" 300 units_everywhere "$p"
        got=$(parts_without_units "$p")
        [ "$got" = 0 ] || die "$p: $got active part(s) of flows_local have no prov_units projection part"
        got=$(chq "$p" "SELECT count() FROM system.tables WHERE database = 'sanzu' AND name IN ($SINK_LOCALS)
                        AND position(engine_full, 'replicated_deduplication_window = 250000') > 0
                        AND position(engine_full, 'replicated_deduplication_window_seconds = 3600') > 0")
        [ "$got" = 6 ] || die "$p: $got of the six tables have replicated_deduplication_window 250000 and 3600 s (6 expected)"
        note "$p: sanzu_unit UInt64 on flows and flows_local; prov_units built on every active part, prov_bm gone; six tables at 250000 / 3600"
    done
    # The texts below are those of clickhouse/raise_generation.sh at d75de96 (branch am/lead-sink-handoff-race):
    # "all replicas show generation N;" and "raise_generation: N of M replica(s) answer".
    # --check prints what every replica holds first and only then refuses (exit 3) because Connect is running, as it
    # is here: exit 0 and exit 3 are both fine, the judgement is the table below. Any other exit is a failed check.
    rc=0
    out=$(clickhouse/raise_generation.sh --helm --namespace "$NS" --release "$REL" --check 2>&1) || rc=$?
    { [ "$rc" = 0 ] || [ "$rc" = 3 ]; } ||
        { printf '%s\n' "$out" >&2; die "raise_generation.sh --helm --check failed (exit $rc)"; }
    printf '%s\n' "$out" | grep -q 'all replicas show generation 0;' ||
        { printf '%s\n' "$out" >&2; die "raise_generation.sh --check: not generation 0 on all replicas"; }
    printf '%s\n' "$out" | grep -Eq "raise_generation: $n of $n replica" ||
        { printf '%s\n' "$out" >&2; die "raise_generation.sh --check: not all $n replicas answered"; }
    note "raise_generation.sh --helm --check: generation 0 on all $n replicas"
}
# --- sink schema checks end

upgrade_from() {
    local old="$work/old" p exporters before ids0 run="$work/run" block
    mkdir -p "$old" "$run"
    git archive "$SANZU_KIND_FROM" | tar -x -C "$old"
    phase "install $SANZU_KIND_FROM"
    # 0.1.1 has no cold storage; its guide turns it on. From 0.2.0 on it is on from the start.
    : >"$work/from.yaml"
    [ "$SANZU_KIND_FROM" = v0.1.1 ] || printf 'clickhouse:\n  coldStorage:\n    enabled: true\n    size: 1Gi\n' >"$work/from.yaml"
    helm install "$REL" "$old/deploy/helm/sanzu" -n "$NS" -f "$old/tests/helm/kind-values.yaml" -f "$work/from.yaml" --timeout 20m \
        >"$work/helm-install.log" 2>&1 || { cat "$work/helm-install.log" >&2; stuck_now; die "helm install of $SANZU_KIND_FROM failed"; }
    wait_tiers
    note "installed $SANZU_KIND_FROM ($(git rev-parse --short "$SANZU_KIND_FROM^{commit}")); migrations: $(chq "SELECT uniqExact(version) FROM sanzu.schema_migrations WHERE version NOT LIKE 'started:%'") applied"

    phase "data on $SANZU_KIND_FROM"
    k apply -f tests/helm/kind/generator.yaml >/dev/null
    producer e2e-producer wAACTQ==
    for d in 0 4 5; do seed "$SEED_EXPORTER" "$d" 1000; done
    sleep 60
    k scale deploy/e2e-generator --replicas=0 >/dev/null
    producer_stop e2e-producer
    wait_for "every acked marker stored" 600 all_stored e2e-producer "$MARKER_EXPORTER"
    wait_for "row count stable" 300 stable_count
    exporters=$(chq "SELECT DISTINCT toString(exporter_address) FROM sanzu.flows ORDER BY 1" |
        sed "s/.*/toIPv6('&')/" | paste -sd, -)
    before="$work/snap.old"
    snapshot "$exporters" > "$before"
    consistent "$before" || { cat "$before" >&2; die "$SANZU_KIND_FROM: raw and rollups differ before the upgrade"; }
    ids0=$(pvc_ids)
    for p in $(chi_pods); do
        note "$SANZU_KIND_FROM $p: mounts $(mounts_of "$p")"
    done
    note "before the upgrade: $(wc -l < "$work/e2e-producer.acked") markers acked and stored; $(totals "$before")"

    producer e2e-during wAACTg==   # keeps writing to Kafka through the whole upgrade

    phase "upgrade by the upgrade guide"
    if [ "$SANZU_KIND_FROM" = v0.1.1 ]; then
        block=$(upgrade_block) || die "docs/upgrade-0.2.0.md: a Helm step's shell block is missing"
    else   # deploy/helm/README.md, "Upgrading an existing release": the same command, and nothing else
        cat "$old/tests/helm/kind-values.yaml" >"$run/values.yaml"
        block='helm upgrade "$REL" deploy/helm/sanzu -n "$NS" -f values.yaml -f "$work/from.yaml" -f "$work/images.yaml" --wait --timeout 20m'
    fi
    ln -s "$root/deploy" "$run/deploy"
    # The block runs as written. One addition an operator makes by hand: their own images.connect in
    # values.yaml (the guide says so); here the image built from this tree.
    (
        cd "$run"
        helm() {
            command helm "$@" || return
            [ "$1 $2" != "get values" ] || cat "$work/images.yaml"
        }
        set -Eeuxo pipefail
        eval "$block"
    ) >"$work/upgrade.log" 2>&1 || { tail -60 "$work/upgrade.log" >&2; stuck_now; die "the upgrade guide's steps failed"; }
    grep -v '^+' "$work/upgrade.log" | grep -v 'found symbolic link' >&2 || true
    note "the upgrade guide's steps ran to the end"

    phase "after the upgrade"
    wait_tiers
    migrations_recorded
    sink_checks
    [ "$ids0" = "$(pvc_ids)" ] || die "the upgrade replaced PVCs: $ids0 -> $(pvc_ids)"
    note "PVCs unchanged by the upgrade: $(tr '\n' ' ' <<<"$ids0")"
    same "$before" "$exporters" "rows stored before the upgrade"
    producer_stop e2e-during
    wait_for "every marker acked during the upgrade stored" 900 all_stored e2e-during "$DURING_EXPORTER"
    wait_for "row count stable" 300 stable_count
    snapshot "toIPv6('$DURING_EXPORTER')" > "$work/snap.during"
    consistent "$work/snap.during" || { cat "$work/snap.during" >&2; die "rows written during the upgrade: raw and rollups differ"; }
    note "during the upgrade: $(wc -l < "$work/e2e-during.acked") markers acked, 0 missing; raw = rollups on both replicas; $(totals "$work/snap.during")"
    seed "$LATE_EXPORTER" 6 500   # older than the 3 hot days: written straight to cold
    for p in $(chi_pods); do
        wait_for "$p: late rows on cold" 120 late_on_cold "$p"
    done
    note "rows inserted after the upgrade with time_received 6 days old landed on cold on both replicas"
    storage_checks "$exporters, toIPv6('$DURING_EXPORTER'), toIPv6('$LATE_EXPORTER')"
    grafana_checks
}
late_on_cold() {
    [ "$(chq "$1" "SELECT count() > 0 AND min(_part IN (SELECT name FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active AND disk_name = 'cold')) FROM sanzu.flows_local WHERE exporter_address = toIPv6('$LATE_EXPORTER')")" = 1 ]
}

fresh_cold() {
    local d exporters
    phase "fresh install, coldStorage.enabled"
    printf 'clickhouse:\n  coldStorage:\n    enabled: true\n    size: 1Gi\n' > "$work/cold.yaml"
    helm install "$REL" deploy/helm/sanzu -n "$NS" -f tests/helm/kind-values.yaml -f "$work/images.yaml" \
        -f "$work/cold.yaml" --timeout 20m >"$work/helm-install.log" 2>&1 ||
        { cat "$work/helm-install.log" >&2; stuck_now; die "helm install failed"; }
    wait_tiers
    migrations_recorded
    [ "$(pvc_ids | grep -c '^cold-')" = "$(chi_pods | wc -l)" ] || die "no cold PVC per replica: $(pvc_ids)"
    note "PVCs: $(k get pvc -o jsonpath='{range .items[*]}{.metadata.name}:{.spec.resources.requests.storage} {end}')"
    producer e2e-producer wAACTQ==
    for d in 0 4 5; do seed "$SEED_EXPORTER" "$d" 1000; done
    sleep 45
    producer_stop e2e-producer
    wait_for "every acked marker stored" 600 all_stored e2e-producer "$MARKER_EXPORTER"
    wait_for "row count stable" 300 stable_count
    exporters="toIPv6('$MARKER_EXPORTER'), toIPv6('$SEED_EXPORTER')"
    note "$(wc -l < "$work/e2e-producer.acked") markers acked, 0 missing"
    storage_checks "$exporters"
    grafana_checks
}

if [ -n "${SANZU_KIND_FROM:-}" ]; then upgrade_from; else fresh_cold; fi
phase end
log "summary (cluster $name):"
for l in "${TIMINGS[@]}"; do printf '  %s\n' "$l" >&2; done
for l in "${SUMMARY[@]}"; do printf '  %s\n' "$l" >&2; done
log "PASS"
