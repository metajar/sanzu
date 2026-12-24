#!/usr/bin/env bash
# make helm-kind: install deploy/helm/sanzu on a throwaway kind cluster, kill one pod of each
# tier while a marker producer (tests/helm/kind/marker-producer.yaml) writes to Kafka with acks=all, and check that no acknowledged
# record is lost (PRD milestone 5 exit). Also runs the backup CronJob against an in-cluster S3,
# then upgrades to a chart copy that adds a column and checks migrations finish before Connect rolls.
# Slow (~10 min) and heavy (~9 GiB of requests), so it is not in the default suite.
#
# Steps: kind cluster -> load images -> prometheus-operator CRDs + Strimzi + Altinity operators
# -> S3 (tests/helm/kind/s3.yaml) -> helm install with tests/helm/kind-values.yaml -> generator
# -> marker producer -> kill phase -> assertions -> backup -> upgrade -> dlq replay Job -> summary. The cluster
# and temp files are always deleted (trap), also on failure or Ctrl-C.
#
# Env: SANZU_KIND_KEEP=1  keep the cluster on exit (prints the kubeconfig and delete command)
#      SANZU_KIND_NAME    cluster name (default sanzu-helm-e2e-<random>)
#      SANZU_KIND_UPGRADE=0  skip the upgrade phase
#      SANZU_KIND_REPLAY=0   skip the DLQ replay Job phase
#      SANZU_KIND_PUBLISHED=1 build and load no image: the node pulls the chart's default images (without a login)
#      SANZU_KIND_FROM=v0.1.1 instead of the phases above: install that ref, upgrade it to this tree by
#                             the Helm steps of docs/upgrade-0.2.0.md, check data and tiered storage.
#                             From v0.2.0 on: by a plain helm upgrade (deploy/helm/README.md)
#      SANZU_KIND_COLD=1      instead: fresh install with coldStorage.enabled, check tiered storage
#                             (both: tests/helm/kind/storage_check.sh)
# NOT covered: more than one shard, autoscaling, a LoadBalancer Service (goflow2 is ClusterIP here), Prometheus
# scraping (the monitoring objects are only accepted by the API server), more than one node zone, a real S3 or TLS ingress.
set -Eeuo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
. tests/helm/tools.sh
need helm kubectl kind

KIND_NODE_IMAGE=kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0
STRIMZI_URL=https://github.com/strimzi/strimzi-kafka-operator/releases/download/1.3.1/strimzi-kafka-operator-helm-3-chart-1.3.1.tgz
STRIMZI_SHA=a244949a63447acc2630f00b89d3854f013cf84601654ae27b1c687cf1d70dfe
ALTINITY_URL=https://github.com/Altinity/clickhouse-operator/releases/download/release-0.27.4/altinity-clickhouse-operator-0.27.4.tgz
ALTINITY_SHA=b06241f34f07ebc611090edc4be036a4d4d1c680f82f4df1c5496cc808cb7a13
# The chart's default Connect and goflow2 images are Sanzu builds (the chart refuses the stock ones): build both from this
# tree and load them into the node under tags of their own (the :<VERSION> tags are shared by every checkout on the host).
# SANZU_KIND_PUBLISHED=1: build and load nothing and set no images:, so that the node pulls the chart's defaults.
CONNECT_IMAGE_KIND=sanzu-connect:kind-$(git rev-parse --short HEAD)
GOFLOW2_IMAGE_KIND=sanzu-goflow2:kind-$(git rev-parse --short HEAD)
# Images in the host Docker cache are loaded into the node to save pulls (others are pulled).
LOAD_IMAGES="clickhouse/clickhouse-server:26.8.55.16 clickhouse/clickhouse-keeper:26.8.55.16
 $GOFLOW2_IMAGE_KIND prom/node-exporter:v1.13.1 $CONNECT_IMAGE_KIND grafana/grafana:13.3.2
 quay.io/strimzi/operator:1.3.1 quay.io/strimzi/kafka:1.3.1-kafka-4.3.2
 altinity/clickhouse-operator:0.27.4 altinity/metrics-exporter:0.27.4"
# The 0.1.1 chart of the upgrade run uses the stock images.
[ -z "${SANZU_KIND_FROM:-}" ] || LOAD_IMAGES="$LOAD_IMAGES netsampler/goflow2:v2.2.7 redpandadata/connect:4.121.0"

REL=sanzu NS=sanzu
KAFKA=sanzu-kafka CHI=sanzu
MARKER_EXPORTER=::ffff:192.0.2.77
cache="${HELM_SCHEMA_CACHE:-$root/tests/helm/.cache}"
# rnd CHARS N: N random characters (bounded input, so no SIGPIPE under pipefail).
rnd() { head -c 4096 /dev/urandom | LC_ALL=C tr -dc "$1" | cut -c "1-$2"; }
name="${SANZU_KIND_NAME:-sanzu-helm-e2e-$(rnd a-z0-9 6)}"
work=$(mktemp -d "${TMPDIR:-/tmp}/sanzu-helm-kind.XXXXXX")
export KUBECONFIG="$work/kubeconfig"
t0=$(date +%s)
declare -a TIMINGS=() SUMMARY=()

log() { printf '[%s +%4ss] %s\n' "$(date +%H:%M:%S)" "$(( $(date +%s) - t0 ))" "$*" >&2; }
die() { log "FAIL: $*"; exit 1; }
phase_start=0 phase_name=""
phase() {
    local now; now=$(date +%s)
    [ -n "$phase_name" ] && TIMINGS+=("$(printf '%-28s %5ss' "$phase_name" $((now - phase_start)))")
    phase_name="$1" phase_start=$now
    [ "$1" = end ] || log "== $1"
}

cleanup() {
    local rc=$?
    trap - EXIT INT TERM
    if [ $rc -ne 0 ] && [ -s "$KUBECONFIG" ]; then
        log "failure diagnostics (rc=$rc):"
        kubectl get pods -A -o wide 2>/dev/null | grep -v -E 'kube-system.*(coredns|etcd|kube-|kindnet)' >&2 || true
        kubectl -n "$NS" get kafka,kafkanodepool,kafkatopic,kafkauser,chi,chk,job 2>/dev/null >&2 || true
        kubectl -n "$NS" get events --sort-by=.lastTimestamp 2>/dev/null | tail -25 >&2 || true
        log "containers that restarted (last termination):"
        kubectl get pods -A -o jsonpath='{range .items[*]}{range .status.containerStatuses[?(@.restartCount>0)]}{.name} restarts={.restartCount} last={.lastState.terminated.reason} exit={.lastState.terminated.exitCode}{"\n"}{end}{end}' >&2 2>/dev/null || true
        log "marker producer logs (non-ACK lines):"
        kubectl -n "$NS" logs e2e-producer 2>/dev/null | grep -v '^ACK ' | tail -20 >&2 || true
        log "migrate Job logs (all containers):"
        kubectl -n "$NS" logs -l job-name="$REL-clickhouse-migrate" --all-containers --prefix --tail=30 >&2 2>/dev/null || true
        for p in $(kubectl -n "$NS" get pods -l "clickhouse.altinity.com/chi=$CHI" -o name 2>/dev/null); do
            log "$p: remote_servers for cluster sanzu"
            kubectl -n "$NS" exec "$p" -c clickhouse -- sh -c \
                'grep -l "<sanzu>" -r /etc/clickhouse-server/config.d 2>/dev/null | xargs -r grep -o "<host>[^<]*</host>"' >&2 || true
        done
    fi
    if [ "${SANZU_KIND_KEEP:-}" = 1 ]; then
        log "SANZU_KIND_KEEP=1: cluster $name kept. KUBECONFIG=$KUBECONFIG"
        log "delete with: kind delete cluster --name $name && rm -rf $work"
    else
        log "deleting kind cluster $name"
        kind delete cluster --name "$name" >/dev/null 2>&1 || true
        rm -rf "$work"
    fi
    exit $rc
}
trap cleanup EXIT
trap 'log "interrupted"; exit 130' INT TERM

# fetch NAME URL SHA -> path in $cache/operators
fetch() {
    local f="$cache/operators/$1"
    mkdir -p "$cache/operators"
    if [ "$(sha256sum "$f" 2>/dev/null | cut -d' ' -f1)" != "$3" ]; then
        curl -fsSL -o "$f.tmp" "$2" || die "download failed: $2"
        [ "$(sha256sum "$f.tmp" | cut -d' ' -f1)" = "$3" ] || { rm -f "$f.tmp"; die "checksum mismatch: $2"; }
        mv "$f.tmp" "$f"
    fi
    echo "$f"
}

# try_for TIMEOUT_S CMD...: retry CMD (a command or a function) every 5 s; 1 on timeout.
try_for() {
    local end=$(( $(date +%s) + $1 )); shift
    until "$@" >/dev/null 2>&1; do
        [ "$(date +%s)" -lt "$end" ] || return 1
        sleep 5
    done
}
# wait_for DESC TIMEOUT_S CMD...: like try_for, but fail the run on timeout.
wait_for() {
    local desc=$1 timeout=$2; shift 2
    try_for "$timeout" "$@" || die "timed out after ${timeout}s: $desc"
}

k() { kubectl -n "$NS" "$@"; }
chi_pods() { k get pods -l "clickhouse.altinity.com/chi=$CHI" -o name | sed 's#pod/##'; }
keeper_pods() { k get pods -l "clickhouse-keeper.altinity.com/chk=$REL-keeper" -o name | sed 's#pod/##'; }
broker_pods() { k get pods -l "strimzi.io/cluster=$KAFKA,strimzi.io/kind=Kafka,strimzi.io/broker-role=true" -o name | sed 's#pod/##'; }
admin_pw() { k get secret "$REL-clickhouse-users" -o jsonpath='{.data.admin-password}' | base64 -d; }
# chq [POD] SQL: run a query as sanzu_admin inside a ClickHouse pod (local native port).
chq() {
    local pod
    if [ $# -gt 1 ]; then pod=$1; shift; else pod=$(chi_pods | sed -n 1p); fi
    k exec "$pod" -c clickhouse -- clickhouse-client --user sanzu_admin --password "$ADMIN_PW" -q "$1"
}
kafka_ready() { [ "$(k get kafka "$KAFKA" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" = True ]; }
chi_completed() { [ "$(k get chi "$CHI" -o jsonpath='{.status.status}')" = Completed ]; }
# under-replicated partitions of flows-raw / flows-dlq, from the Kafka Exporter.
urp() {
    k exec "deploy/$KAFKA-kafka-exporter" -- curl -s localhost:9404/metrics |
        awk '/^kafka_topic_partition_under_replicated_partition\{.*topic="flows-/ {s += $NF; n++}
             END {print (n ? s : "none")}'
}
no_urp() { [ "$(urp)" = 0 ]; }
ch_replicas_healthy() {
    local p
    for p in $(chi_pods); do
        [ "$(chq "$p" "SELECT count() FROM system.replicas WHERE database = 'sanzu' AND (is_readonly OR is_session_expired)")" = 0 ] || return 1
    done
}
pods_ready() { k wait --for=condition=Ready pod "$@" --timeout=5s; }
. tests/helm/kind/wait.sh   # wait_tiers: fails at once on a pod that cannot start

# ------------------------------------------------------------------------------- cluster
phase "kind cluster"
log "cluster $name, kubeconfig $KUBECONFIG"
kind create cluster --name "$name" --image "$KIND_NODE_IMAGE" --config tests/helm/kind/cluster.yaml \
    --kubeconfig "$KUBECONFIG" --wait 600s >/dev/null 2>&1 || die "kind create cluster failed"

if [ "${SANZU_KIND_PUBLISHED:-}" = 1 ]; then
    phase "published images (nothing built or loaded)"
    : > "$work/images.yaml"
else
phase "load images"
DOCKER_BUILDKIT=1 docker build -q --target connect -t "$CONNECT_IMAGE_KIND" -f enrichers/build/Dockerfile enrichers >/dev/null ||
    die "building the Sanzu Connect image"
make -s goflow2-image GOFLOW2_IMAGE="$GOFLOW2_IMAGE_KIND" >/dev/null ||
    die "building the Sanzu goflow2 image"
printf 'images:\n  connect: %s\n  goflow2: %s\n' "$CONNECT_IMAGE_KIND" "$GOFLOW2_IMAGE_KIND" > "$work/images.yaml"
for img in $LOAD_IMAGES; do
    docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img" >/dev/null || die "pull $img"
done
# Not `kind load docker-image`: with Docker's containerd image store it exports every platform
# of a multi-arch image and ctr fails on the blobs that are not local. Save one platform instead.
# shellcheck disable=SC2086
docker save --platform linux/amd64 $LOAD_IMAGES |
    docker exec -i "$name-control-plane" ctr --namespace=k8s.io images import \
        --platform linux/amd64 --digests --snapshotter=overlayfs - >/dev/null ||
    die "loading images into the kind node failed"
fi

phase "operators"
HELM_SCHEMA_CACHE="$cache" tests/helm/schemas.sh
for f in "$cache"/src/promop-*-v0.95.2.yaml; do
    kubectl apply --server-side -f "$f" >/dev/null
done
strimzi_tgz=$(fetch strimzi-kafka-operator-helm-3-chart-1.3.1.tgz "$STRIMZI_URL" "$STRIMZI_SHA")
altinity_tgz=$(fetch altinity-clickhouse-operator-0.27.4.tgz "$ALTINITY_URL" "$ALTINITY_SHA")
helm install strimzi "$strimzi_tgz" -n strimzi --create-namespace --set watchAnyNamespace=true >/dev/null
helm install ch-op "$altinity_tgz" -n kube-system >/dev/null
kubectl -n strimzi rollout status deploy/strimzi-cluster-operator --timeout=15m >/dev/null
kubectl -n kube-system rollout status deploy/ch-op-altinity-clickhouse-operator --timeout=15m >/dev/null

phase "S3 (SeaweedFS)"
s3_key="e2e$(rnd a-z0-9 12)"
s3_secret="$(rnd A-Za-z0-9 32)"
kubectl apply -f tests/helm/kind/s3.yaml >/dev/null
printf '{"identities":[{"name":"backup","credentials":[{"accessKey":"%s","secretKey":"%s"}],"actions":["Admin","Read","Write","List","Tagging"]}]}' \
    "$s3_key" "$s3_secret" > "$work/s3.json"
kubectl -n sanzu-e2e-s3 create secret generic s3-config --from-file=s3.json="$work/s3.json" >/dev/null
kubectl -n sanzu-e2e-s3 rollout status deploy/s3 --timeout=15m >/dev/null
wait_for "S3 bucket" 600 kubectl -n sanzu-e2e-s3 exec deploy/s3 -- sh -c \
    'echo "s3.bucket.create -name sanzu-backups" | weed shell -master=localhost:9333 2>&1 | grep -q "created bucket\|already exist"'
kubectl create namespace "$NS" >/dev/null
k create secret generic sanzu-e2e-backup-s3 \
    --from-literal=access-key-id="$s3_key" --from-literal=secret-access-key="$s3_secret" >/dev/null

if [ -n "${SANZU_KIND_FROM:-}" ] || [ "${SANZU_KIND_COLD:-}" = 1 ]; then
    . tests/helm/kind/storage_check.sh
    exit 0
fi

# ------------------------------------------------------------------------------- chart
phase "helm install"
# No --wait: the goflow2 Service is ClusterIP here, and readiness is checked below per tier.
# Helm still waits for the post-install migrations hook Job.
helm install "$REL" deploy/helm/sanzu -n "$NS" -f tests/helm/kind-values.yaml -f "$work/images.yaml" --timeout 20m \
    >"$work/helm-install.log" 2>&1 || { cat "$work/helm-install.log" >&2; stuck_now; die "helm install failed"; }

phase "wait for tiers"
wait_tiers
# Every replica must have the full schema (the migrations ran ON CLUSTER on all of them).
schema_report=""
schema_same=1
for p in $(chi_pods); do
    n=$(chq "$p" "SELECT count() FROM system.tables WHERE database = 'sanzu'")
    hosts=$(chq "$p" "SELECT count() FROM system.clusters WHERE cluster = 'sanzu'")
    schema_report+=" $p: $n sanzu tables, $hosts hosts in cluster sanzu;"
    [ "$n" -gt 0 ] && [ "$n" = "${n_first:=$n}" ] || schema_same=0
done
log "schema:$schema_report"
[ "$schema_same" = 1 ] || die "ClickHouse replicas differ in schema (did migrations run before every replica joined the cluster?):$schema_report"
# Query-text logs expire after clickhouse.queryLogTTLDays (15 by default) on every replica. Only
# this test merges the operator's own config.d (which defines query_log with an <engine>) with
# the chart's. Log tables are created on first use: query_log must exist (SYSTEM FLUSH LOGS
# after the queries above); the other two must have the TTL wherever they exist.
ttl_report=""
for p in $(chi_pods); do
    chq "$p" "SYSTEM FLUSH LOGS" >/dev/null || die "$p: SYSTEM FLUSH LOGS failed"
    for t in query_log query_thread_log query_views_log; do
        eng=$(chq "$p" "SELECT engine_full FROM system.tables WHERE database = 'system' AND name = '$t'")
        if [ -z "$eng" ]; then
            [ "$t" != query_log ] || die "$p: no system.query_log after SYSTEM FLUSH LOGS"
            continue
        fi
        grep -q 'TTL event_date + toIntervalDay(15)' <<<"$eng" || die "$p: system.$t has no 15-day TTL: $eng"
        ttl_report+=" $p/$t"
    done
    # every other system log: 7 days (clickhouse.systemLogTTLDays), merged with the operator's files
    bad=$(chq "$p" "SELECT name FROM system.tables WHERE database = 'system' AND endsWith(name, '_log')
                    AND engine LIKE '%MergeTree' AND name NOT IN ('query_log', 'query_thread_log', 'query_views_log')
                    AND position(engine_full, '_date + toIntervalDay(7)') = 0")
    [ -z "$bad" ] || die "$p: system logs without the 7-day TTL: $bad"
    dbg=$(chq "$p" "SELECT count() FROM system.text_log WHERE level IN ('Debug', 'Trace', 'Test') AND event_time > now() - INTERVAL 5 MINUTE")
    [ "$dbg" = 0 ] || die "$p: system.text_log has $dbg debug/trace lines (logger level not information?)"
done
log "15-day TTL on:$ttl_report; every other system log 7 days, no debug lines"
SUMMARY+=("query-text log TTL 15 days on:$ttl_report; other system logs 7 days; logger information")

# ------------------------------------------------------------------------------- traffic
phase "generator rows"
k apply -f tests/helm/kind/generator.yaml >/dev/null
k rollout status deploy/e2e-generator --timeout=15m >/dev/null
gen_where="exporter_address != toIPv6('$MARKER_EXPORTER')"
gen_rows() { chq "SELECT count() FROM sanzu.flows WHERE $gen_where"; }
has_gen_rows() { [ "$(gen_rows)" -gt 0 ]; }
wait_for "generator rows in sanzu.flows" 900 has_gen_rows
gen_before=$(gen_rows)
log "generator rows so far: $gen_before"

phase "grafana"
graf=$(k get deploy -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=grafana" -o name | sed -n 1p)
[ -n "$graf" ] || die "no Grafana Deployment (grafana.enabled)"
k rollout status "$graf" --timeout=15m >/dev/null || die "$graf not Ready"
# gapi METHOD PATH [JSON]: Grafana HTTP API from inside its pod, as the admin from the chart Secret
# (the pod's GF_SECURITY_ADMIN_* env, so no credential leaves the pod).
gapi() {
    k exec -i "$graf" -- sh -c 'curl -sS -m 30 -u "$GF_SECURITY_ADMIN_USER:$GF_SECURITY_ADMIN_PASSWORD" \
        -H "Content-Type: application/json" -X "$1" "http://localhost:3000$2" ${3:+--data-binary @-}' \
        sh "$1" "$2" "${3:-}" <<<"${3:-}"
}
jget() { python3 -I -c 'import json,sys; d=json.load(sys.stdin); print(eval(sys.argv[1], {"d": d}))' "$1"; }
ds_health() { [ "$(gapi GET /api/datasources/uid/clickhouse/health | jget 'd.get("status")')" = OK ]; }
if ! try_for 600 ds_health; then
    log "Grafana datasource health: $(gapi GET /api/datasources/uid/clickhouse/health)"
    die "Grafana datasource clickhouse is not healthy"
fi
q='{"from":"now-1h","to":"now","queries":[{"refId":"A","datasource":{"type":"grafana-clickhouse-datasource","uid":"clickhouse"},"editorType":"sql","queryType":"table","format":1,"rawSql":"SELECT count() FROM sanzu.flows"}]}'
g_query() {
    gapi POST /api/ds/query "$q" > "$work/grafana-query.json" &&
        jget 'd["results"]["A"]["frames"][0]["data"]["values"][0][0]' < "$work/grafana-query.json"
}
try_for 300 g_query || { cat "$work/grafana-query.json" >&2; die "Grafana query through datasource clickhouse failed"; }
g_count=$(g_query)
[ "$g_count" -gt 0 ] 2>/dev/null || { cat "$work/grafana-query.json" >&2; die "Grafana query returned no rows: $g_count"; }
want_dash=$(find grafana/dashboards -maxdepth 1 -name '*.json' | wc -l)
n_dash=$(gapi GET '/api/search?type=dash-db&limit=5000' | jget 'len([x for x in d if x.get("folderTitle") == "Sanzu"])')
[ "$n_dash" = "$want_dash" ] || die "Grafana folder Sanzu has $n_dash dashboards, want $want_dash"
# The grafana ClickHouse user is read-only: an INSERT must be refused.
gpw=$(k get secret "$REL-clickhouse-users" -o jsonpath='{.data.grafana-password}' | base64 -d)
if ins=$(k exec "$(chi_pods | sed -n 1p)" -c clickhouse -- clickhouse-client --user grafana --password "$gpw" \
        -q "INSERT INTO sanzu.flows (time_received) VALUES (now())" 2>&1); then
    die "ClickHouse user grafana could INSERT into sanzu.flows"
fi
grep -q -E 'READONLY|ACCESS_DENIED|Not enough privileges|readonly' <<<"$ins" ||
    die "INSERT as grafana failed for an unexpected reason: $ins"
SUMMARY+=("grafana: datasource clickhouse OK (TLS 9440), query count() = $g_count, $n_dash/$want_dash dashboards in folder Sanzu, INSERT as grafana refused ($(grep -m1 -o -E 'Code: [0-9]+' <<<"$ins"))")

# Prometheus' clickhouse-exporters query (the PodMonitor sends prometheus/prometheus.yaml's SQL)
# runs as sanzu_metrics, whose flow grants are only the rollup columns it reads: it must return
# exporter series across every shard (Distributed `secret` keeps the initial user), and raw
# flows must stay denied.
mpw=$(k get secret "$REL-clickhouse-users" -o jsonpath='{.data.metrics-password}' | base64 -d)
exp_sql=$(python3 - prometheus/prometheus.yaml <<'PY'
import sys
lines = open(sys.argv[1]).read().splitlines()
i = next(n for n, l in enumerate(lines) if l.strip() == "- job_name: clickhouse-exporters")
i = next(n for n in range(i, len(lines)) if lines[n].strip() == "- >-")
ind = len(lines[i + 1]) - len(lines[i + 1].lstrip())
out = []
for l in lines[i + 1:]:
    if l.strip() and len(l) - len(l.lstrip()) < ind:
        break
    out.append(l.strip())
print(" ".join(x for x in out if x))
PY
)
mq() { k exec "$(chi_pods | sed -n 1p)" -c clickhouse -- clickhouse-client --user sanzu_metrics --password "$mpw" -q "$1"; }
exp_out=$(mq "$exp_sql" 2>&1) || die "clickhouse-exporters query as sanzu_metrics failed: $exp_out"
n_exp=$(grep -c '^sanzu_exporter_last_flow_age_seconds{' <<<"$exp_out" || true)
[ "$n_exp" -gt 0 ] || die "clickhouse-exporters query as sanzu_metrics returned no exporter series: $exp_out"
if raw=$(mq "SELECT 1 FROM sanzu.flows LIMIT 1" 2>&1); then die "sanzu_metrics could read sanzu.flows"; fi
grep -q -E 'ACCESS_DENIED|Not enough privileges' <<<"$raw" || die "sanzu.flows as sanzu_metrics failed for an unexpected reason: $raw"
SUMMARY+=("sanzu_metrics: clickhouse-exporters query OK ($n_exp exporter series), sanzu.flows refused ($(grep -m1 -o -E 'Code: [0-9]+' <<<"$raw"))")

phase "marker producer"
k create configmap e2e-producer --from-file=tests/helm/kind/marker-producer.yaml \
    --from-file=connect/tests/fixtures/flow_v4.json --from-file=connect/proto/flow.proto >/dev/null
k apply -f tests/helm/kind/producer.yaml >/dev/null
k wait pod/e2e-producer --for=condition=Ready --timeout=10m >/dev/null
# grep -c reads everything: grep -q would SIGPIPE kubectl and fail under pipefail.
first_ack() { [ "$(k logs e2e-producer | grep -c '^ACK ')" -gt 0 ]; }
wait_for "first acked marker" 600 first_ack
sleep 20   # some markers before the first kill

# ------------------------------------------------------------------------------- kill phase
# kill TIER MODE POD: kill one pod, then wait until the tier has recovered.
#   graceful: kubectl delete (SIGTERM, grace period; the controller recreates the pod).
#   crash:    SIGKILL of the main container's init process from the kind node's runtime (no
#             SIGTERM, no grace period, no shutdown hooks); the kubelet restarts the container in
#             the same pod. Not `kubectl delete --force`: the kubelet still sends SIGTERM for that.
# Records the highest acked marker id before the kill and after recovery (KILLS), so the
# assertions can report acked vs stored markers per kill window.
declare -a KILLS=()
kill_pod() {
    local tier=$1 mode=$2 pod=$3 s e uid c rc0 a0 a1 info=""
    [ -n "$pod" ] || die "no $tier pod to kill"
    s=$(date +%s)
    uid=$(k get pod "$pod" -o jsonpath='{.metadata.uid}')
    a0=$(acked_hi)
    case $tier in
        kafka) info="leads $(leader_parts "$pod")/24 flows-raw partitions" ;;
        clickhouse) info="$(recent_inserts "$pod") ingest INSERTs in last 30s" ;;
    esac
    log "kill $tier pod $pod ($mode) at acked id $a0${info:+; $info}"
    if [ "$mode" = crash ]; then
        c=$(main_ctr "$tier" "$pod")
        rc0=$(restarts "$pod" "$c")
        hard_kill "$pod" "$c" || die "hard kill of $pod/$c failed"
        wait_for "$pod/$c restarted after SIGKILL and Ready" 900 ctr_restarted "$pod" "$c" "$rc0"
        info+="${info:+; }exit $(k get pod "$pod" -o jsonpath="{.status.containerStatuses[?(@.name==\"$c\")].lastState.terminated.exitCode}")"
    else
        k delete pod "$pod" --wait=false >/dev/null
    fi
    case $tier in
        goflow2|connect)
            # Old pod gone (a terminating pod can still look Ready) and every replica Ready.
            [ "$mode" = crash ] || wait_for "$pod gone" 600 pod_gone "$pod"
            wait_for "$tier replicas Ready" 600 deploy_full "$tier" ;;
        kafka)
            [ "$mode" = crash ] || wait_for "broker $pod replaced and Ready" 900 pod_replaced "$pod" "$uid"
            wait_for "Kafka Ready" 900 kafka_ready
            wait_for "no under-replicated partitions" 900 no_urp ;;
        clickhouse)
            [ "$mode" = crash ] || wait_for "replica $pod replaced and Ready" 900 pod_replaced "$pod" "$uid"
            wait_for "CHI Completed" 900 chi_completed
            wait_for "ClickHouse replicas writable" 600 ch_replicas_healthy ;;
        keeper)
            [ "$mode" = crash ] || wait_for "keeper $pod replaced and Ready" 600 pod_replaced "$pod" "$uid"
            wait_for "ClickHouse replicas writable" 600 ch_replicas_healthy ;;
    esac
    e=$(date +%s)
    a1=$(acked_hi)
    KILLS+=("$tier|$mode|$pod|$((e - s))|$a0|$a1|$info")
    log "recovered $tier in $((e - s))s, acked id now $a1"
    sleep 15   # let traffic flow on the recovered tier before the next kill
}
acked_hi() { k logs e2e-producer | awk '$1 == "ACK" && $2 + 0 > m { m = $2 + 0 } END { print m + 0 }'; }
# main_ctr TIER POD: the container to SIGKILL (the tier's server, not a sidecar).
main_ctr() {
    case $1 in
        kafka|connect|clickhouse) echo "$1" ;;
        *) k get pod "$2" -o jsonpath='{.spec.containers[0].name}' ;;
    esac
}
restarts() { k get pod "$1" -o jsonpath="{.status.containerStatuses[?(@.name==\"$2\")].restartCount}"; }
# hard_kill POD CONTAINER: SIGKILL the container's init process (host PID from crictl on the
# kind node). When a PID namespace's init dies, the kernel SIGKILLs every process left in it.
# (`kill -9 1` inside the container does nothing: a namespace's init ignores it.)
hard_kill() {
    local node cid pid
    node=$(k get pod "$1" -o jsonpath='{.spec.nodeName}')
    cid=$(k get pod "$1" -o jsonpath="{.status.containerStatuses[?(@.name==\"$2\")].containerID}")
    cid=${cid#*://}
    [ -n "$cid" ] || return 1
    pid=$(docker exec "$node" crictl inspect -o go-template --template '{{.info.pid}}' "$cid")
    [ "$pid" -gt 1 ] 2>/dev/null || return 1
    log "SIGKILL $1/$2: node $node, container ${cid:0:12}, host pid $pid"
    docker exec "$node" kill -KILL "$pid"
}
ctr_restarted() {
    local rc; rc=$(restarts "$1" "$2")
    [ -n "$rc" ] && [ "$rc" -gt "$3" ] && pods_ready "$1"
}
# leader_parts BROKER_POD: how many flows-raw partitions it leads (node id = pod name suffix).
leader_parts() {
    k exec "deploy/$KAFKA-kafka-exporter" -- curl -s localhost:9404/metrics |
        awk -v id="${1##*-}" '/^kafka_topic_partition_leader\{.*topic="flows-raw"/ && $NF == id {n++} END {print n + 0}'
}
# recent_inserts POD: sanzu_ingest INSERTs this replica finished in the last 30 s.
recent_inserts() {
    chq "$1" "SELECT count() FROM system.query_log WHERE user = 'sanzu_ingest' AND query_kind = 'Insert' AND type = 'QueryFinish' AND event_time > now() - 30 SETTINGS log_queries = 0" 2>/dev/null || echo 0
}
# busiest_chi: the replica that served the most sanzu_ingest INSERTs in the last 30 s.
busiest_chi() {
    local p n best="" bn=-1
    for p in $(chi_pods); do
        n=$(recent_inserts "$p"); n=${n:-0}
        if [ "$n" -gt "$bn" ]; then bn=$n; best=$p; fi
    done
    echo "$best"
}
pod_gone() { ! k get pod "$1" >/dev/null 2>&1; }
# pod_replaced NAME OLD_UID: a pod of that name with another UID exists and is Ready.
pod_replaced() {
    local u
    u=$(k get pod "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null) || return 1
    [ -n "$u" ] && [ "$u" != "$2" ] && pods_ready "$1"
}
# deploy_full COMPONENT: exactly spec.replicas pods (none terminating), all Ready.
deploy_full() {
    local want pods ready
    want=$(k get deploy "$REL-$1" -o jsonpath='{.spec.replicas}')
    pods=$(k get pods -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=$1" -o name | wc -l)
    ready=$(k get pods -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=$1" \
        -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | grep -c True)
    [ "$pods" = "$want" ] && [ "$ready" = "$want" ]
}
pick() { "$@" | shuf -n1; }
phase "kill phase"
deploy_pods() { k get pods -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=$1" \
    --field-selector=status.phase=Running -o name | sed 's#pod/##'; }
kill_pod goflow2 graceful "$(pick deploy_pods goflow2)"
kill_pod connect graceful "$(pick deploy_pods connect)"
kill_pod connect crash "$(pick deploy_pods connect)"
b1=$(pick broker_pods)
kill_pod kafka graceful "$b1"
kill_pod kafka crash "$(broker_pods | grep -v -x "$b1" | shuf -n1)"
kill_pod clickhouse graceful "$(pick chi_pods)"
# Crash the replica that is serving Connect's INSERTs right now, mid-insert.
kill_pod clickhouse crash "$(busiest_chi)"
k1=$(pick keeper_pods)
kill_pod keeper graceful "$k1"
kill_pod keeper crash "$(keeper_pods | grep -v -x "$k1" | shuf -n1)"
last_kill=$(date +%s)

phase "drain"
sleep 30
# SIGTERM: Connect stops the input and lets in-flight writes finish (or not report them).
k exec e2e-producer -- sh -c 'kill -TERM 1'
producer_done() { case "$(k get pod e2e-producer -o jsonpath='{.status.phase}')" in Succeeded|Failed) ;; *) return 1 ;; esac; }
wait_for "marker producer exit" 600 producer_done
k logs e2e-producer > "$work/producer.log"
grep -v '^ACK ' "$work/producer.log" | tail -20 >&2 || true
awk '$1 == "ACK" { print $2 }' "$work/producer.log" | sort -n -u > "$work/acked-ids"
acked=$(grep -c '^ACK ' "$work/producer.log" || true)
acked_ids=$(wc -l < "$work/acked-ids")
produced=$(tail -1 "$work/acked-ids")
[ "$acked_ids" -gt 0 ] || die "no marker was acked"
marker_sub="SELECT IPv4StringToNum(replaceOne(IPv6NumToString(src_addr), '::ffff:', '')) - 167772160 AS id
            FROM sanzu.flows WHERE exporter_address = toIPv6('$MARKER_EXPORTER')"
# missing: acked ids not (yet) in ClickHouse; written to $work/missing-ids.
missing() {
    chq "SELECT DISTINCT id FROM ($marker_sub) ORDER BY id" > "$work/ch-ids" || return 2
    comm -23 <(sort -u "$work/acked-ids") <(sort -u "$work/ch-ids") > "$work/missing-ids"
    wc -l < "$work/missing-ids"
}
none_missing() { [ "$(missing)" = 0 ]; }
# Connect may still be working through lag from the kills.
try_for 600 none_missing || log "not every acked marker is in ClickHouse after 10 min"

# ------------------------------------------------------------------------------- assertions
phase "assertions"
n_missing=$(missing)
read -r m_rows m_uniq <<<"$(chq "SELECT count(), uniqExact(id) FROM ($marker_sub)")"
dup_ratio=$(awk -v r="$m_rows" -v u="$m_uniq" 'BEGIN { printf "%.4f", (u ? r / u - 1 : 0) }')
# DLQ size from the Kafka Exporter (current - oldest offset over all partitions).
dlq_total=$(k exec "deploy/$KAFKA-kafka-exporter" -- curl -s localhost:9404/metrics | awk '
    /^kafka_topic_partition_current_offset\{.*topic="flows-dlq"/ {c += $NF; n++}
    /^kafka_topic_partition_oldest_offset\{.*topic="flows-dlq"/ {o += $NF}
    END {print (n ? c - o : "none")}')
gen_after=$(chq "SELECT count() FROM sanzu.flows WHERE $gen_where AND time_received > toDateTime($last_kill)")
SUMMARY+=("markers acked by Kafka: $acked delivery reports, $acked_ids distinct ids (highest id $produced)")
SUMMARY+=("markers in ClickHouse: rows $m_rows, distinct $m_uniq, acked ids missing $n_missing, duplicate ratio $dup_ratio")
SUMMARY+=("flows-dlq: $dlq_total records")
SUMMARY+=("generator rows: $gen_before before kills, $gen_after received after the last kill")
fail=0
[ "$n_missing" = 0 ] || { log "LOST acked markers: $n_missing of $acked_ids, e.g. $(head -5 "$work/missing-ids" | tr '\n' ' ')"; fail=1; }
[ "$m_rows" -ge "$acked_ids" ] || { log "marker rows $m_rows < acked $acked_ids"; fail=1; }
# An empty DLQ implies no marker on it.
[ "$dlq_total" = 0 ] || { log "flows-dlq is not empty: $dlq_total records"; fail=1; }
[ "$gen_after" -gt 0 ] || { log "no generator rows after the last kill"; fail=1; }
# Markers are written round-robin to partition id % 24: count the partitions acked markers span.
acked_parts=$(awk '{ p[$1 % 24] = 1 } END { n = 0; for (x in p) n++; print n }' "$work/acked-ids")
stored_parts=$(awk '{ p[$1 % 24] = 1 } END { n = 0; for (x in p) n++; print n }' "$work/ch-ids")
SUMMARY+=("marker partitions: acked ids span $acked_parts/24 flows-raw partitions, stored ids $stored_parts/24")
[ "$acked_parts" -ge 20 ] || { log "acked markers span only $acked_parts of 24 partitions"; fail=1; }
# Per kill: acked vs stored marker ids in the window from the kill to the tier's recovery.
SUMMARY+=("$(printf '%-10s %-8s %-28s %6s %7s %7s %7s  %s' tier mode pod recov acked stored missing note)")
for kl in "${KILLS[@]}"; do
    IFS='|' read -r t m p rec a0 a1 note <<<"$kl"
    w_acked=$(awk -v a="$a0" -v b="$a1" '$1 > a && $1 <= b' "$work/acked-ids" | wc -l)
    w_stored=$(awk -v a="$a0" -v b="$a1" '$1 > a && $1 <= b' "$work/ch-ids" | wc -l)
    w_miss=$(awk -v a="$a0" -v b="$a1" '$1 > a && $1 <= b' "$work/missing-ids" | wc -l)
    SUMMARY+=("$(printf '%-10s %-8s %-28s %5ss %7s %7s %7s  ids %s-%s %s' "$t" "$m" "$p" "$rec" "$w_acked" "$w_stored" "$w_miss" "$((a0 + 1))" "$a1" "$note")")
done
if [ "$n_missing" != 0 ]; then
    log "missing acked ids by partition (id % 24): $(awk '{ c[$1 % 24]++ } END { for (p in c) printf "p%s=%s ", p, c[p] }' "$work/missing-ids")"
    log "missing acked ids (first 40): $(head -40 "$work/missing-ids" | tr '\n' ' ')"
fi

# ------------------------------------------------------------------------------- backup
phase "backup"
cj=$(k get cronjob -o name | sed -n 1p | sed 's#cronjob.batch/##')
[ -n "$cj" ] || die "no backup CronJob rendered"
k create job e2e-backup --from="cronjob/$cj" >/dev/null
if ! k wait job/e2e-backup --for=condition=Complete --timeout=10m >/dev/null; then
    k logs job/e2e-backup --tail=40 >&2 || true
    die "backup job did not complete"
fi
s3x() { kubectl -n sanzu-e2e-s3 exec deploy/s3 -- sh -c "$1"; }
# The CronJob writes s3://sanzu-backups/<yyyymmddThhmmssZ>/; take the newest prefix.
prefix=$(s3x 'curl -s -H "Accept: application/json" http://localhost:8888/buckets/sanzu-backups/' |
    grep -o '"FullPath": *"/buckets/sanzu-backups/[^"]*"' | sed 's#.*/sanzu-backups/##; s#"$##' | sort | tail -1)
[ -n "$prefix" ] || die "no backup prefix in s3://sanzu-backups"
s3x "echo 'fs.tree /buckets/sanzu-backups/$prefix' | weed shell -master=localhost:9333" > "$work/s3-tree" 2>&1 || true
s3x "curl -s http://localhost:8888/buckets/sanzu-backups/$prefix/.backup" > "$work/backup-meta" 2>&1 || true
[ -s "$work/backup-meta" ] || { log "backup $prefix has no .backup metadata file"; fail=1; }
n_files=$(grep -c -- '──' "$work/s3-tree" || true)
for t in flows_5m_local flows_1h_local; do
    if grep -q "$t" "$work/s3-tree" && grep -q "$t" "$work/backup-meta"; then
        SUMMARY+=("backup $prefix: sanzu.$t in .backup metadata and objects")
    else
        log "backup $prefix: sanzu.$t missing from objects or .backup metadata"; fail=1
    fi
done
SUMMARY+=("backup $prefix: $n_files entries under s3://sanzu-backups/$prefix")
[ "$fail" = 0 ] || { head -40 "$work/s3-tree" >&2; }

# ------------------------------------------------------------------------------- upgrade
# A "next release" that adds a column and a Connect that writes it, upgraded under traffic: the
# migrate Job must finish before any new Connect pod exists, and nothing may go to flows-dlq.
# Last, so that it cannot disturb the kill-phase results.
upgrade_phase() {
    local chart="$work/chart" on dlq0 dlq1 uids0 job_uid0 job_uid done_at created p u n=0 first=""
    cp -RL deploy/helm/sanzu "$chart"   # -L: files/* are symlinks into the repo
    # Name the cluster the way the shipped migrations do.
    on=$(grep -h -m1 -o 'ON CLUSTER [^ ]*' "$chart"/files/clickhouse/migrations/0001_*.sql | sed -n 1p)
    [ -n "$on" ] || die "no ON CLUSTER clause in migration 0001"
    for t in flows_local flows; do
        echo "ALTER TABLE sanzu.$t $on ADD COLUMN IF NOT EXISTS upgrade_probe UInt8 DEFAULT 0;"
    done > "$chart/files/clickhouse/migrations/9000_upgrade_probe.sql"
    # a step after the hot path (either form): the row gets the new column
    sed -i "s/^\( *\)- resource: flow_\\\${CONNECT_PIPELINE:native}\$/&\n\1- mutation: 'root.upgrade_probe = 1'/" "$chart/files/connect/pipeline.yaml"
    [ "$(grep -c 'root.upgrade_probe = 1' "$chart/files/connect/pipeline.yaml")" = 1 ] ||
        die "could not add upgrade_probe to the copied pipeline.yaml"

    dlq_end() {
        k exec "deploy/$KAFKA-kafka-exporter" -- curl -s localhost:9404/metrics | awk '
            /^kafka_topic_partition_current_offset\{.*topic="flows-dlq"/ {c += $NF; n++}
            END {print (n ? c : "none")}'
    }
    connect_pods() { k get pods -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=connect" \
        -o jsonpath='{range .items[*]}{.metadata.uid} {.metadata.creationTimestamp} {.metadata.name}{"\n"}{end}'; }
    dlq0=$(dlq_end)
    [ "$dlq0" != none ] || die "no flows-dlq offsets from the Kafka Exporter"
    uids0=$(connect_pods | cut -d' ' -f1)
    job_uid0=$(k get job "$REL-clickhouse-migrate" -o jsonpath='{.metadata.uid}')

    helm upgrade "$REL" "$chart" -n "$NS" -f tests/helm/kind-values.yaml -f "$work/images.yaml" --wait --timeout 20m \
        >"$work/helm-upgrade.log" 2>&1 || { cat "$work/helm-upgrade.log" >&2; die "helm upgrade failed"; }
    wait_for "Connect rolled" 600 deploy_full connect

    job_uid=$(k get job "$REL-clickhouse-migrate" -o jsonpath='{.metadata.uid}')
    [ "$job_uid" != "$job_uid0" ] || die "the upgrade did not run a new migrate Job"
    k logs "job/$REL-clickhouse-migrate" -c migrate > "$work/migrate-upgrade.log"
    grep -q 'applying 9000_upgrade_probe.sql' "$work/migrate-upgrade.log" ||
        { cat "$work/migrate-upgrade.log" >&2; die "the upgrade's migrate Job did not apply 9000_upgrade_probe.sql"; }
    done_at=$(k get job "$REL-clickhouse-migrate" -o jsonpath='{.status.completionTime}')
    [ -n "$done_at" ] || die "migrate Job has no completionTime"
    # RFC 3339 UTC strings order as text. Timestamps have 1 s resolution, so equal passes.
    while read -r u created p; do
        grep -q -x "$u" <<<"$uids0" && die "Connect pod $p survived the upgrade (no rollout)"
        [[ ! "$created" < "$done_at" ]] || die "Connect pod $p created $created, before the migrate Job completed $done_at"
        n=$((n + 1))
        if [ -z "$first" ] || [[ "$created" < "$first" ]]; then first=$created; fi
    done < <(connect_pods)
    [ "$n" -gt 0 ] || die "no Connect pods after the upgrade"

    probe_rows() { chq "SELECT count() FROM sanzu.flows WHERE upgrade_probe = 1"; }
    has_probe_rows() { [ "$(probe_rows)" -gt 0 ]; }
    wait_for "rows with upgrade_probe = 1" 300 has_probe_rows
    sleep 15   # anything the new pods reject would be on flows-dlq by now
    dlq1=$(dlq_end)
    [ "$dlq1" = "$dlq0" ] || die "flows-dlq grew across the upgrade: end offset $dlq0 -> $dlq1"
    SUMMARY+=("upgrade: migrate Job completed $done_at, first of $n new Connect pods created $first")
    SUMMARY+=("upgrade: flows-dlq end offset $dlq0 -> $dlq1, $(probe_rows) rows with upgrade_probe = 1")
}
if [ "${SANZU_KIND_UPGRADE:-1}" != 0 ]; then
    phase "upgrade"
    upgrade_phase
else
    SUMMARY+=("upgrade: skipped (SANZU_KIND_UPGRADE=0)")
fi

# The DLQ replay Job (templates/connect/dlq-replay.yaml) on the cluster: TLS, SCRAM and its ACLs.
# ClickHouse rejects every 5th generator flow for a while (CHECK constraint, as tests/dlq_replay.sh
# does on Docker); then a dry run must count them and write nothing, and a real run must store each
# of them exactly once.
replay_phase() {
    local t_add t_drop on b a dlq0 dlq1 log out replayed
    on=$(grep -h -m1 -o 'ON CLUSTER [^ ]*' deploy/helm/sanzu/files/clickhouse/migrations/0001_*.sql | sed -n 1p)
    dlq_end() {
        k exec "deploy/$KAFKA-kafka-exporter" -- curl -s localhost:9404/metrics | awk '
            /^kafka_topic_partition_current_offset\{.*topic="flows-dlq"/ {c += $NF; n++}
            END {print (n ? c : "none")}'
    }
    window() { chq "SELECT count() FROM sanzu.flows WHERE src_port % 5 = 0
                    AND time_received BETWEEN toDateTime($((t_add - 120))) AND toDateTime($t_drop)"; }
    # settled: the window count and the DLQ end offset unchanged over 15 s (Connect may still be
    # catching up after the kill phase, and a replica may still be fetching parts).
    settled() {
        local s0 s1
        s0="$(window) $(dlq_end)"; sleep 15; s1="$(window) $(dlq_end)"
        [ "$s0" = "$s1" ]
    }
    run_job() { # run_job DRY -> job log in $work/replay-DRY.log
        helm template "$REL" deploy/helm/sanzu -n "$NS" -f tests/helm/kind-values.yaml -f "$work/images.yaml" \
            --set dlqReplay.enabled=true --set "dlqReplay.dryRun=$1" --set dlqReplay.class=insert:469 \
            --show-only templates/connect/dlq-replay.yaml 2>/dev/null | k apply -f - >/dev/null ||
            die "applying the dlq-replay Job (dryRun=$1)"
        k wait --for=condition=complete "job/$REL-dlq-replay" --timeout=600s >/dev/null || {
            k logs "job/$REL-dlq-replay" --tail=40 >&2 || true; die "dlq-replay Job (dryRun=$1) did not complete"; }
        k logs "job/$REL-dlq-replay" > "$work/replay-$1.log"
        k delete job "$REL-dlq-replay" --wait >/dev/null
        k delete configmap "$REL-dlq-replay" --ignore-not-found >/dev/null
    }
    dlq0=$(dlq_end)
    t_add=$(date +%s)
    chq "ALTER TABLE sanzu.flows_local $on ADD CONSTRAINT kind_reject CHECK src_port % 5 != 0" >/dev/null
    dlq_grew() { [ "$(dlq_end)" -gt "$dlq0" ]; }
    wait_for "rejected rows on flows-dlq" 300 dlq_grew
    sleep 20
    chq "ALTER TABLE sanzu.flows_local $on DROP CONSTRAINT kind_reject" >/dev/null
    t_drop=$(date +%s)
    wait_for "row count and flows-dlq settled after the drop" 600 settled
    dlq1=$(dlq_end)
    b=$(window)

    run_job true
    out=$(grep '^total=' "$work/replay-true.log") || { cat "$work/replay-true.log" >&2; die "dry run printed no summary"; }
    grep -q " replayed=$((dlq1 - dlq0)) " <<<" $out " ||
        { cat "$work/replay-true.log" >&2; die "dry run: want replayed=$((dlq1 - dlq0)) (DLQ growth), got: $out"; }
    a=$(window)
    [ "$a" = "$b" ] || die "rows in the window changed during the dry run: $b -> $a"

    run_job false
    out=$(grep '^total=' "$work/replay-false.log") || { cat "$work/replay-false.log" >&2; die "replay printed no summary"; }
    replayed=$(sed -n 's/.* replayed=\([0-9]*\) .*/\1/p' <<<"$out")
    [ "$replayed" = $((dlq1 - dlq0)) ] || { cat "$work/replay-false.log" >&2; die "replay: want replayed=$((dlq1 - dlq0)), got: $out"; }
    wait_for "row count settled after the replay" 300 settled
    a=$(window)
    [ "$a" = $((b + replayed)) ] || die "replay stored $((a - b)) rows, want exactly $replayed"
    run_job false
    out=$(grep '^total=' "$work/replay-false.log") || die "second replay printed no summary"
    grep -q ' replayed=0 ' <<<" $out " || die "second replay with the same group: $out"
    [ "$(window)" = "$a" ] || die "second replay changed the row count"
    SUMMARY+=("dlq replay Job: $replayed rejected rows on flows-dlq, dry run wrote nothing, replay stored $((a - b)), second run replayed 0")
}
if [ "${SANZU_KIND_REPLAY:-1}" != 0 ]; then
    phase "dlq replay"
    replay_phase
else
    SUMMARY+=("dlq replay: skipped (SANZU_KIND_REPLAY=0)")
fi

phase end
log "summary (cluster $name):"
for l in "${TIMINGS[@]}"; do printf '  %s\n' "$l" >&2; done
for l in "${SUMMARY[@]}"; do printf '  %s\n' "$l" >&2; done
printf '  %-28s %5ss\n' "total" $(( $(date +%s) - t0 )) >&2
[ "$fail" = 0 ] || die "helm-kind checks failed"
log "PASS"
