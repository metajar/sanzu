#!/usr/bin/env bash
# Drive one load run on the cluster. Needs `prepare.sh` to have run (out/), the Helm release
# installed (README "Run book"), and kubectl pointed at the cluster (KUBE_CONTEXT).
#
#   run.sh check      read-only preflight: namespace, Connect ready, enrichment data mounted, topic, secrets
#   run.sh up         create the loader ConfigMap + Job, wait until every generator pod is ready
#   run.sh measure    sleep WARMUP s, then measure.sh for WINDOW s (exit 0 PASS / 1 FAIL / 3 INVALID)
#   run.sh down       delete the Job and ConfigMap this run created (nothing else)
#   run.sh all        check, up, measure, down (down also after a FAIL; Connect then drains the backlog)
#   run.sh status     generator pods and the Job
set -euo pipefail
. "$(dirname "$0")/lib.sh"
OUT=$K8S_DIR/out
cmd=${1:-}; shift || true

need_out() { [ -f "$OUT/loadgen-job.yaml" ] && [ -f "$OUT/params.env" ] || die "run prepare.sh first"
  # shellcheck disable=SC1091
  . "$OUT/params.env"      # RATE, PODS, DURATION ... as prepare.sh rendered them (override env vars of the same name)
}

check() {
  need_out
  kc get ns "$NS" >/dev/null || die "namespace $NS not reachable"
  ready=$(kc get deploy "$FULLNAME-connect" -o jsonpath='{.status.readyReplicas}')
  want=$(kc get deploy "$FULLNAME-connect" -o jsonpath='{.spec.replicas}')
  [ "${ready:-0}" = "$want" ] || die "Connect: $ready/$want replicas ready"
  pod=$(kc get pods -l app.kubernetes.io/component=connect -o jsonpath='{.items[0].metadata.name}')
  kc exec "$pod" -- ls /connect/data/gen/interfaces.blobl /connect/data/gen/geoip.mmdb >/dev/null \
    || die "Connect has no bench enrichment data at /connect/data/gen (values-bench.yaml, build-data-image.sh)"
  n=$(kc exec "$pod" -- sh -c 'wc -c < /connect/data/gen/interfaces.blobl' 2>/dev/null || echo 0)
  [ "${n:-0}" -gt 1000000 ] || echo "WARNING: interfaces.blobl is ${n:-?} bytes; the bench fleet's is 1265213 (sample data in use? the hit ratios will not match the Docker runs)" >&2
  kc get kafkatopic "$KAFKA_TOPIC" >/dev/null || die "KafkaTopic $KAFKA_TOPIC missing"
  kc get secret "$KAFKA_PRODUCER_USER" "$KAFKA_CONSUMER_USER" "$KAFKA_NAME-cluster-ca-cert" "$CH_SECRET" >/dev/null \
    || die "a Kafka user / CA / ClickHouse secret is missing"
  echo "check ok: Connect $ready/$want ready, bench data mounted, topic and secrets present"
}

up() {
  need_out
  kc get job "$LOADGEN_JOB" >/dev/null 2>&1 && die "Job $LOADGEN_JOB exists: run.sh down first"
  # server-side: a client-side apply stores the whole ConfigMap again in an annotation (256 KiB limit)
  kc apply --server-side --force-conflicts -f "$OUT/configmap.yaml"
  kc apply -f "$OUT/loadgen-job.yaml"
  echo "waiting for $PODS generator pods (image pull on first use)..."
  kc wait --for=condition=Ready pod -l app.kubernetes.io/component=loadgen --timeout=600s
  kc get pods -l app.kubernetes.io/component=loadgen -o wide
  echo "generators up at $(date -u +%T); they produce for ${DURATION}s"
}

measure() {
  need_out
  echo "warm-up ${WARMUP}s..."; sleep "$WARMUP"
  RATE=$RATE "$K8S_DIR/measure.sh" "$@"
}

down() {
  kc delete job "$LOADGEN_JOB" --ignore-not-found --wait=true
  kc delete configmap "$LOADGEN_JOB-config" --ignore-not-found
}

case $cmd in
  check) check ;;
  up) up ;;
  measure) measure "$@" ;;
  down) down ;;
  status) kc get job "$LOADGEN_JOB"; kc get pods -l app.kubernetes.io/component=loadgen -o wide ;;
  all) check; up; rc=0; measure "$@" || rc=$?; down; exit "$rc" ;;
  *) sed -n '2,12p' "$0"; exit 2 ;;
esac
