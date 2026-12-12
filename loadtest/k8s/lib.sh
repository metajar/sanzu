# shellcheck shell=bash
# shellcheck disable=SC2034  # variables are used by the scripts that source this
# Shared settings for loadtest/k8s scripts. Source it: . "$(dirname "$0")/lib.sh"
# Every knob is an environment variable; the scripts' --help lists the ones they use.
K8S_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$K8S_DIR/../.." && pwd)

NS=${NS:-sanzu}                          # namespace of the Helm release
RELEASE=${RELEASE:-sanzu}                # Helm release name
FULLNAME=${FULLNAME:-$RELEASE}           # chart fullname (fullnameOverride, else the release name)
KUBE_CONTEXT=${KUBE_CONTEXT:-}           # kubectl context ("" = current)
KAFKA_NAME=${KAFKA_NAME:-$FULLNAME-kafka}      # Strimzi Kafka CR (chart: kafka.name)
CHI_NAME=${CHI_NAME:-$FULLNAME}                # ClickHouseInstallation (chart: clickhouse.name)
CH_SECRET=${CH_SECRET:-$FULLNAME-clickhouse-users}
CH_USER=${CH_USER:-sanzu_admin}
KAFKA_TOPIC=${KAFKA_TOPIC:-flows-raw}
KAFKA_GROUP=${KAFKA_GROUP:-sanzu-connect}
KAFKA_PRODUCER_USER=${KAFKA_PRODUCER_USER:-$FULLNAME-goflow2}   # KafkaUser with Write on flows-raw (chart: goflow2's)
KAFKA_CONSUMER_USER=${KAFKA_CONSUMER_USER:-$FULLNAME-connect}   # KafkaUser with Read+Describe (measure.sh only)

RATE=${RATE:-50000}                      # target flows/s, all generator pods together
PODS=${PODS:-10}                         # generator pods (RATE/PODS must be a multiple of 100)
WARMUP=${WARMUP:-180}                    # s between generators running and the start of the window
WINDOW=${WINDOW:-900}                    # s measured (default 15 min)
LOADGEN_SLACK=${LOADGEN_SLACK:-180}      # s the generators run past warm-up + window
CARDINALITY=${CARDINALITY:-pool}         # pool | zipf (loadtest/README.md)
LOADGEN_IMAGE=${LOADGEN_IMAGE:-redpandadata/connect:4.121.0}   # what loadtest/compose.override.yaml pins
LOADGEN_CPU_REQUEST=${LOADGEN_CPU_REQUEST:-500m}
LOADGEN_CPU_LIMIT=${LOADGEN_CPU_LIMIT:-2}
LOADGEN_MEM_REQUEST=${LOADGEN_MEM_REQUEST:-256Mi}
LOADGEN_MEM_LIMIT=${LOADGEN_MEM_LIMIT:-768Mi}
LOADGEN_JOB=${LOADGEN_JOB:-sanzu-loadgen}
LOADGEN_EXCLUDE_CONTROL_PLANE=${LOADGEN_EXCLUDE_CONTROL_PLANE:-1}  # keep generators off nodes labelled control-plane

# ---- UDP load generator (udp/): NetFlow v9 / IPFIX -> the collector Service (RATE, PODS, WARMUP, WINDOW, LOADGEN_SLACK as above)
UDPGEN_JOB=${UDPGEN_JOB:-sanzu-udpgen}
UDPGEN_IMAGE=${UDPGEN_IMAGE:-python:3.13.18-alpine3.24}     # stdlib python; sender.py + flowgen.py come from a ConfigMap
UDPGEN_CPU_REQUEST=${UDPGEN_CPU_REQUEST:-100m}              # ~0.07-0.1 CPU at 5k flows/s (udp/README); start-up builds the flow pool: ~7 CPU-s
UDPGEN_CPU_LIMIT=${UDPGEN_CPU_LIMIT:-1}
UDPGEN_MEM_REQUEST=${UDPGEN_MEM_REQUEST:-64Mi}
UDPGEN_MEM_LIMIT=${UDPGEN_MEM_LIMIT:-192Mi}
UDPGEN_FORMAT=${UDPGEN_FORMAT:-mixed}                       # mixed | netflow9 | ipfix
UDPGEN_RECORDS=${UDPGEN_RECORDS:-28}                        # flow records per datagram (1-30)
UDPGEN_POPULATION=${UDPGEN_POPULATION:-100000}              # distinct flows per pod
UDPGEN_TEMPLATE_INTERVAL=${UDPGEN_TEMPLATE_INTERVAL:-10}    # s between template datagrams
UDPGEN_PORT=${UDPGEN_PORT:-2055}                            # chart goflow2.service.netflowPort
UDPGEN_TARGET=${UDPGEN_TARGET:-$FULLNAME-goflow2.$NS.svc}   # the ClusterIP Service (never the LoadBalancer / ServiceLB address)
COLLECTOR_SELECTOR=${COLLECTOR_SELECTOR:-app.kubernetes.io/component=goflow2}   # Deployment or DaemonSet pods
COLLECTOR_METRICS_PORT=${COLLECTOR_METRICS_PORT:-8080}      # goflow2 /metrics
COLLECTOR_UDP_PORT=${COLLECTOR_UDP_PORT:-9100}              # udp-metrics sidecar (node_netstat_Udp_*); "" = not deployed
UDPGEN_METRICS_PORT=${UDPGEN_METRICS_PORT:-9102}            # sender /metrics
SCRAPE_CMD=${SCRAPE_CMD:-}                                  # default: kubectl get --raw .../pods/<pod>:<port>/proxy/metrics; else "$SCRAPE_CMD <pod> <port>" prints the metrics

die() { echo "$(basename "$0"): $*" >&2; exit 2; }
kc() { kubectl ${KUBE_CONTEXT:+--context "$KUBE_CONTEXT"} -n "$NS" "$@"; }
kcc() { kubectl ${KUBE_CONTEXT:+--context "$KUBE_CONTEXT"} "$@"; }   # no namespace
stamp() { date -u +%Y%m%dT%H%M%SZ; }
