#!/usr/bin/env bash
# Build everything the cluster run needs, locally (no cluster access, no Docker):
#   out/loader.yaml       the loader config: loadtest/gen_data.py at RATE/PODS flows/s for the run
#                         duration, output switched to Strimzi's TLS + SCRAM listener (mkloader.py)
#   out/configmap.yaml    ConfigMap <job>-config holding it
#   out/loadgen-job.yaml  the Indexed Job (manifests/loadgen-job.yaml.tmpl)
#   out/gen/              the bench fleet enrichment data (-> build-data-image.sh)
# Same seed and epoch as the Docker bench, so out/gen is byte-identical to loadtest/data/gen there.
# Needs python3 and kubectl (client only: `create configmap --dry-run=client` with KUBECONFIG=/dev/null, no cluster contact). Writes loadtest/data/
# (gitignored; the Docker bench's directory, so do not run this during a Docker bench run).
#
# Knobs (environment, lib.sh has the list): RATE PODS WARMUP WINDOW LOADGEN_SLACK CARDINALITY NS RELEASE
#   LOADGEN_* ; zipf mode also takes the LOADTEST_* variables of loadtest/README.md. LOADTEST_POOL defaults to 4000 here (ConfigMap size).
set -euo pipefail
. "$(dirname "$0")/lib.sh"
[ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ] && { sed -n '2,15p' "$0"; exit 0; }

[ $((RATE % PODS)) -eq 0 ] || die "RATE=$RATE is not a multiple of PODS=$PODS"
PER_POD=$((RATE / PODS))
[ $((PER_POD % 100)) -eq 0 ] || die "RATE/PODS=$PER_POD must be a multiple of 100 (the loader ticks every 10 ms with PER_POD/100 flows; anything else rounds the rate)"
DURATION=$((WARMUP + WINDOW + LOADGEN_SLACK))
# The loader config carries its record pool inline (216 B per record) and goes into a ConfigMap, which
# holds 1 MiB: 20000 records (the Docker bench's pool) are 4.3 MB. 4000 fit. Pool mode then has at most
# 4000 distinct addresses; zipf mode draws addresses per flow and only keeps templates in the pool.
export LOADTEST_POOL=${LOADTEST_POOL:-4000}
OUT=$K8S_DIR/out
mkdir -p "$OUT"

# threads of the loader pipeline = its CPU limit (zipf mode needs ~1 CPU per 20k flows/s, pool ~125k)
export LOADTEST_LOADER_CPUS=${LOADTEST_LOADER_CPUS:-${LOADGEN_CPU_LIMIT%m}}
case "$LOADTEST_LOADER_CPUS" in *[!0-9.]*|"") die "LOADGEN_CPU_LIMIT=$LOADGEN_CPU_LIMIT: use whole CPUs (2) for the loader thread count" ;; esac

python3 "$REPO/loadtest/gen_data.py" --rate "$PER_POD" --duration "$DURATION" --cardinality "$CARDINALITY"
python3 "$K8S_DIR/mkloader.py" "$REPO/loadtest/data/loader.yaml" "$OUT/loader.yaml"
rm -rf "$OUT/gen"; cp -r "$REPO/loadtest/data/gen" "$OUT/gen"
cp "$REPO/loadtest/data/fleet.json" "$OUT/fleet.json"

size=$(wc -c < "$OUT/loader.yaml")
[ "$size" -le 1000000 ] || die "loader.yaml is $size bytes: over what a ConfigMap holds (1 MiB). Lower LOADTEST_POOL (now $LOADTEST_POOL)"

KUBECONFIG=/dev/null kubectl create configmap "$LOADGEN_JOB-config" --namespace "$NS" --from-file=loader.yaml="$OUT/loader.yaml" \
  --dry-run=client -o yaml > "$OUT/configmap.yaml"

export NS RELEASE PODS LOADGEN_IMAGE LOADGEN_CPU_REQUEST LOADGEN_CPU_LIMIT LOADGEN_MEM_REQUEST LOADGEN_MEM_LIMIT \
  LOADGEN_EXCLUDE_CONTROL_PLANE KAFKA_TOPIC
export JOB=$LOADGEN_JOB
export DEADLINE=$((DURATION + 900))
export KAFKA_BOOTSTRAP="$KAFKA_NAME-kafka-bootstrap.$NS.svc:9093"
export KAFKA_USER=$KAFKA_PRODUCER_USER
export KAFKA_CA_SECRET="$KAFKA_NAME-cluster-ca-cert"
python3 "$K8S_DIR/render.py" "$K8S_DIR/manifests/loadgen-job.yaml.tmpl" "$OUT/loadgen-job.yaml"

cat > "$OUT/params.env" <<P
RATE=$RATE
PODS=$PODS
PER_POD=$PER_POD
DURATION=$DURATION
CARDINALITY=$CARDINALITY
LOADGEN_IMAGE=$LOADGEN_IMAGE
P
echo "prepare: $PODS pods x $PER_POD flows/s = $RATE flows/s for ${DURATION}s ($CARDINALITY) -> $OUT"
