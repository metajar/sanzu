#!/usr/bin/env bash
# Drive one UDP load run on the cluster. Needs `udp/prepare.sh` to have run (udp/out/), the Helm release installed
# (../README.md, udp/README.md "Run book") and kubectl pointed at the cluster (KUBE_CONTEXT).
#
#   run.sh check      read-only preflight: collector pods ready and what producer flags they run, the Service, Kafka objects
#   run.sh up         create the sender ConfigMap + Job, wait until every sender pod is ready
#   run.sh measure    sleep WARMUP s, then measure.sh for WINDOW s (verdict, exit 0 PASS / 1 FAIL)
#   run.sh down       delete the Job and ConfigMap this run created (nothing else)
#   run.sh all        check, up, measure, down (down also after a FAIL)
#   run.sh status     sender and collector pods, the Job
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
UDP_DIR=$K8S_DIR/udp
OUT=$UDP_DIR/out
cmd=${1:-}; shift || true

need_out() { [ -f "$OUT/udpgen-job.yaml" ] && [ -f "$OUT/udpgen-params.env" ] || die "run udp/prepare.sh first"
  # shellcheck disable=SC1091
  . "$OUT/udpgen-params.env"      # RATE, PODS, DURATION ... as prepare.sh rendered them
}

check() {
  need_out
  kc get ns "$NS" >/dev/null || die "namespace $NS not reachable"
  kc get svc "$FULLNAME-goflow2" >/dev/null || die "Service $FULLNAME-goflow2 missing (the UDP target)"
  echo "Service $FULLNAME-goflow2: type=$(kc get svc "$FULLNAME-goflow2" -o jsonpath='{.spec.type}') clusterIP=$(kc get svc "$FULLNAME-goflow2" -o jsonpath='{.spec.clusterIP}') affinity=$(kc get svc "$FULLNAME-goflow2" -o jsonpath='{.spec.sessionAffinity}')"
  names=$(kc get pods -l "$COLLECTOR_SELECTOR" --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{" "}{end}')
  [ -n "$names" ] || die "no running collector pods ($COLLECTOR_SELECTOR)"
  notready=$(kc get pods -l "$COLLECTOR_SELECTOR" -o jsonpath='{range .items[*]}{.metadata.name}{"="}{.status.containerStatuses[?(@.name=="goflow2")].ready}{" "}{end}' | tr ' ' '\n' | grep -c '=false' || true)
  [ "$notready" = 0 ] || die "$notready collector pod(s) not ready"
  echo "collectors: $names"
  first=${names%% *}
  args=$(kc get pod "$first" -o jsonpath='{.spec.containers[?(@.name=="goflow2")].args}')
  echo "collector image: $(kc get pod "$first" -o jsonpath='{.spec.containers[?(@.name=="goflow2")].image}')"
  echo "collector args: $args"
  case $args in *idempotent*) ;; *) echo "WARNING: the collector args have no -transport.kafka.idempotent: this is not the patched producer (images.goflow2), the run measures stock goflow2" >&2 ;; esac
  case $args in *maxopenrequests=1*) ;; *) echo "WARNING: no -transport.kafka.maxopenrequests=1 in the collector args" >&2 ;; esac
  [ -z "$COLLECTOR_UDP_PORT" ] || kc get pod "$first" -o jsonpath='{.spec.containers[*].name}' | grep -q udp-metrics \
    || echo "WARNING: no udp-metrics sidecar (goflow2.udpMetrics.enabled=false): kernel UDP loss will not be measured" >&2
  kc get kafkatopic "$KAFKA_TOPIC" >/dev/null || die "KafkaTopic $KAFKA_TOPIC missing"
  kc get secret "$KAFKA_CONSUMER_USER" "$KAFKA_NAME-cluster-ca-cert" "$CH_SECRET" >/dev/null || die "a Kafka user / CA / ClickHouse secret is missing"
  # the API server's pod proxy is what measure.sh scrapes with (unless SCRAPE_CMD)
  if [ -z "$SCRAPE_CMD" ]; then
    p=${names%% *}
    kc get --raw "/api/v1/namespaces/$NS/pods/$p:$COLLECTOR_METRICS_PORT/proxy/metrics" | grep -q '^goflow2_' \
      || die "cannot scrape $p:$COLLECTOR_METRICS_PORT/metrics through the API server pod proxy (RBAC pods/proxy get?): set SCRAPE_CMD"
  fi
  echo "check ok: ${names// /,} ready, metrics scrapable, topic and secrets present"
}

up() {
  need_out
  kc get job "$UDPGEN_JOB" >/dev/null 2>&1 && die "Job $UDPGEN_JOB exists: run.sh down first"
  kc apply -f "$OUT/udpgen-code.yaml"
  kc apply -f "$OUT/udpgen-job.yaml"
  echo "waiting for $PODS sender pods (image pull on first use, then ~10 s to build the flow pool)..."
  kc wait --for=condition=Ready pod -l app.kubernetes.io/component=udpgen --timeout=600s
  kc get pods -l app.kubernetes.io/component=udpgen -o wide
  echo "senders up at $(date -u +%T); they send for ${DURATION}s"
}

measure() {
  need_out
  echo "warm-up ${WARMUP}s..."; sleep "$WARMUP"
  RATE=$RATE "$UDP_DIR/measure.sh" "$@"
}

down() {
  kc delete job "$UDPGEN_JOB" --ignore-not-found --wait=true
  kc delete configmap "$UDPGEN_JOB-code" --ignore-not-found
}

case $cmd in
  check) check ;;
  up) up ;;
  measure) measure "$@" ;;
  down) down ;;
  status) kc get job "$UDPGEN_JOB"; kc get pods -l app.kubernetes.io/component=udpgen -o wide; kc get pods -l "$COLLECTOR_SELECTOR" -o wide ;;
  all) check; up; rc=0; measure "$@" || rc=$?; down; exit "$rc" ;;
  *) sed -n '2,11p' "$0"; exit 2 ;;
esac
