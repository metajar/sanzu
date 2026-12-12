#!/usr/bin/env bash
# Render the UDP sender Job and its code ConfigMap, locally (no cluster, no Docker):
#   out/udpgen-code.yaml   ConfigMap <job>-code: udp/sender.py + generator/flowgen.py (the encoders it reuses)
#   out/udpgen-job.yaml    the Indexed Job (manifests/udpgen-job.yaml.tmpl)
#   out/udpgen-params.env  the run's parameters (read by run.sh and measure.sh)
# Needs python3 and kubectl (client only: `create configmap --dry-run=client` with KUBECONFIG=/dev/null).
# Knobs (lib.sh): RATE PODS WARMUP WINDOW LOADGEN_SLACK NS RELEASE FULLNAME UDPGEN_*. RATE must be a multiple of PODS.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
[ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ] && { sed -n '2,8p' "$0"; exit 0; }
UDP_DIR=$K8S_DIR/udp
[ $((RATE % PODS)) -eq 0 ] || die "RATE=$RATE is not a multiple of PODS=$PODS"
PER_POD=$((RATE / PODS))
[ "$PER_POD" -ge 1 ] || die "RATE/PODS must be >= 1"
case $UDPGEN_RECORDS in ''|*[!0-9]*) die "UDPGEN_RECORDS=$UDPGEN_RECORDS: a number 1-30";; esac
{ [ "$UDPGEN_RECORDS" -ge 1 ] && [ "$UDPGEN_RECORDS" -le 30 ]; } || die "UDPGEN_RECORDS=$UDPGEN_RECORDS: 1-30 (a datagram must stay under 1,400 B)"
case $UDPGEN_FORMAT in mixed|netflow9|ipfix) ;; *) die "UDPGEN_FORMAT=$UDPGEN_FORMAT: mixed | netflow9 | ipfix";; esac
DURATION=$((WARMUP + WINDOW + LOADGEN_SLACK))
OUT=$UDP_DIR/out
mkdir -p "$OUT"

KUBECONFIG=/dev/null kubectl create configmap "$UDPGEN_JOB-code" --namespace "$NS" \
  --from-file=sender.py="$UDP_DIR/sender.py" --from-file=flowgen.py="$REPO/generator/flowgen.py" \
  --dry-run=client -o yaml > "$OUT/udpgen-code.yaml"

export NS RELEASE PODS PER_POD DURATION UDPGEN_IMAGE UDPGEN_TARGET UDPGEN_PORT UDPGEN_FORMAT UDPGEN_RECORDS UDPGEN_POPULATION \
  UDPGEN_TEMPLATE_INTERVAL UDPGEN_METRICS_PORT UDPGEN_CPU_REQUEST UDPGEN_CPU_LIMIT UDPGEN_MEM_REQUEST UDPGEN_MEM_LIMIT \
  LOADGEN_EXCLUDE_CONTROL_PLANE
export JOB=$UDPGEN_JOB
export DEADLINE=$((DURATION + 900))
python3 "$K8S_DIR/render.py" "$UDP_DIR/manifests/udpgen-job.yaml.tmpl" "$OUT/udpgen-job.yaml"

cat > "$OUT/udpgen-params.env" <<P
RATE=$RATE
PODS=$PODS
PER_POD=$PER_POD
DURATION=$DURATION
UDPGEN_TARGET=$UDPGEN_TARGET
UDPGEN_PORT=$UDPGEN_PORT
UDPGEN_FORMAT=$UDPGEN_FORMAT
UDPGEN_RECORDS=$UDPGEN_RECORDS
P
echo "prepare: $PODS UDP sender pods x $PER_POD flows/s = $RATE flows/s ($UDPGEN_FORMAT, $UDPGEN_RECORDS records/datagram) -> $UDPGEN_TARGET:$UDPGEN_PORT for ${DURATION}s -> $OUT"
