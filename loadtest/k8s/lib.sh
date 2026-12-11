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

die() { echo "$(basename "$0"): $*" >&2; exit 2; }
kc() { kubectl ${KUBE_CONTEXT:+--context "$KUBE_CONTEXT"} -n "$NS" "$@"; }
kcc() { kubectl ${KUBE_CONTEXT:+--context "$KUBE_CONTEXT"} "$@"; }   # no namespace
stamp() { date -u +%Y%m%dT%H%M%SZ; }
