#!/usr/bin/env bash
# Measure a running load against the Sanzu Helm release: over WINDOW seconds (default 900) every
# SAMPLE_INTERVAL seconds (default 30) record
#   produced   flows-raw log-end offsets, summed over the partitions   (kafka-get-offsets in a broker pod)
#   committed / lag   group sanzu-connect                              (kafka-consumer-groups, same pod)
#   stored     count() of sanzu.flows_local on replica 0 of each ClickHouse shard
#   CPU/memory per pod, grouped connect / clickhouse / keeper / kafka / loadgen   (kubectl top pod)
# then the per-minute stored rows by time_received, pod restarts and the Connect "claim is waiting"
# lines, and the verdict (summarize.py): PASS = produced and stored >= 0.98 x target and lag not growing
# over the last 10 min. Every sample also reads /proc/stat on every node (steal.tsv): node CPU steal over
# STEAL_MAX_PCT (default 5; "off" to only record it) or no steal data makes the run INVALID.
# Results: loadtest/k8s/results/<stamp>/ (or RESULTS_DIR). Exit 0 PASS, 1 FAIL, 2 error, 3 INVALID.
#
#   RATE=50000 loadtest/k8s/measure.sh [--window 900] [--interval 30] [--no-wait-loadgen]
#   loadtest/k8s/measure.sh --lag      only print "<lag> <uncommitted partitions>" of the group now (p3.sh)
#
# Reads the cluster only (get, exec running read-only tools, top, logs); changes nothing. Knobs: lib.sh
# (NS RELEASE KUBE_CONTEXT KAFKA_NAME CHI_NAME ...); RATE = the target flows/s; RESULTS_DIR; TAIL (600 s);
# CH_PODS="pod0 pod1" (one replica per shard, if label discovery fails); KAFKA_PROBE_POD.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
INTERVAL=${SAMPLE_INTERVAL:-30}; TAIL=${TAIL:-600}; NOWAIT=0; LAG_ONLY=0
while [ $# -gt 0 ]; do
  case $1 in
    --window) WINDOW=$2; shift 2 ;;
    --interval) INTERVAL=$2; shift 2 ;;
    --no-wait-loadgen) NOWAIT=1; shift ;;
    --lag) LAG_ONLY=1; shift ;;
    -h|--help) sed -n '2,/^set /{/^set /!p}' "$0"; exit 0 ;;
    *) die "unknown argument $1" ;;
  esac
done
if [ "$LAG_ONLY" = 1 ]; then RESULTS_DIR=$(mktemp -d); else RESULTS_DIR=${RESULTS_DIR:-$K8S_DIR/results/$(stamp)}; fi
mkdir -p "$RESULTS_DIR"
LOG=$RESULTS_DIR/measure.log
say() { echo "$(date -u +%H:%M:%S) $*" | tee -a "$LOG" >&2; }

# ---- discovery --------------------------------------------------------------------------------
kc get ns "$NS" >/dev/null || die "cannot reach namespace $NS (context '${KUBE_CONTEXT:-current}')"
kafka_pod=${KAFKA_PROBE_POD:-$(kc get pods -l "strimzi.io/cluster=$KAFKA_NAME,strimzi.io/kind=Kafka" \
  --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')}
[ -n "$kafka_pod" ] || die "no running Kafka broker pod (strimzi.io/cluster=$KAFKA_NAME)"
# ---- Kafka client config inside the probe pod (CA + the Connect user's SCRAM login; removed on exit) ----
bootstrap="$KAFKA_NAME-kafka-bootstrap.$NS.svc:9093"
kpw=$(kc get secret "$KAFKA_CONSUMER_USER" -o jsonpath='{.data.password}' | base64 -d)
kca=$(kc get secret "$KAFKA_NAME-cluster-ca-cert" -o jsonpath='{.data.ca\.crt}' | base64 -d)
KDIR=/tmp/sanzu-measure.$$
# shellcheck disable=SC2329  # runs from the EXIT trap
cleanup() { kc exec "$kafka_pod" -- rm -rf "$KDIR" >/dev/null 2>&1 || true; }
trap cleanup EXIT
{ printf '%s\n' "set -e; umask 077; mkdir -p $KDIR/log; cat > $KDIR/ca.pem <<'CA'"; printf '%s\n' "$kca"; echo CA
  cat <<P
cat > $KDIR/client.properties <<'PROPS'
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$KAFKA_CONSUMER_USER" password="$kpw";
ssl.truststore.type=PEM
ssl.truststore.location=$KDIR/ca.pem
PROPS
P
} | kc exec -i "$kafka_pod" -- sh -s >>"$LOG" 2>&1

# Runs in the broker pod: its own JVM must not inherit the broker's heap, JMX agent or log4j settings.
kafka_probe() {
  kc exec "$kafka_pod" -- sh -c "
    unset KAFKA_OPTS KAFKA_JMX_OPTS JMX_PORT KAFKA_JVM_PERFORMANCE_OPTS KAFKA_LOG4J_OPTS
    export KAFKA_HEAP_OPTS='-Xms32m -Xmx160m' LOG_DIR=$KDIR/log
    B=/opt/kafka/bin
    echo '#offsets'
    \$B/kafka-get-offsets.sh --bootstrap-server $bootstrap --command-config $KDIR/client.properties --topic $1 --time -1
    echo '#group'
    \$B/kafka-consumer-groups.sh --bootstrap-server $bootstrap --command-config $KDIR/client.properties --describe --group $KAFKA_GROUP
  " 2>>"$RESULTS_DIR/kafka.err"
}
# stdin: kafka_probe output -> "produced committed lag uncommitted"
parse_probe() {
  awk -v topic="$KAFKA_TOPIC" '
    /^#offsets/ {mode=1; next}  /^#group/ {mode=2; next}
    mode==1 { n=split($0,a,":"); if (n==3 && a[1]==topic) {p+=a[3]; parts++} }
    mode==2 && $2==topic && $3 ~ /^[0-9]+$/ { if ($4 ~ /^[0-9]+$/) {c+=$4; l+=$6; got++} }
    END { printf "%d\t%d\t%d\t%d\n", p, c, l, parts-got }'
}

ch_count() { kc exec "$1" -c clickhouse -- clickhouse-client --user "$CH_USER" --password "$ch_pw" -q "SELECT count() FROM sanzu.flows_local"; }

top_sample() {   # t component pod cpu_m mem_mi
  local t=$1
  kc top pod --no-headers 2>>"$LOG" | awk -v t="$t" -v f="$FULLNAME" -v k="$KAFKA_NAME" '
    function mi(s,  v) { v=s+0; if (s ~ /Gi$/) return v*1024; if (s ~ /Ki$/) return v/1024; if (s ~ /Mi$/) return v; return v/1048576 }
    { n=$1; c="other"
      if (n ~ ("^" f "-connect-")) c="connect"
      else if (n ~ /^chi-/) c="clickhouse"
      else if (n ~ /^chk-/ || n ~ /keeper/) c="keeper"
      else if (n ~ ("^" k "-")) c=(n ~ /entity-operator|exporter/ ? "kafka-ops" : "kafka")
      else if (n ~ /loadgen/) c="loadgen"
      cpu=$2; sub(/m$/,"",cpu)
      printf "%s\t%s\t%s\t%d\t%d\n", t, c, n, cpu, mi($3) }'
}

if [ "$LAG_ONLY" = 1 ]; then
  probe=$(kafka_probe "$KAFKA_TOPIC" | parse_probe) || die "Kafka probe failed: $(tail -n 3 "$RESULTS_DIR/kafka.err")"
  read -r produced committed lag uncommitted <<<"$probe"
  rm -rf "$RESULTS_DIR"
  [ "$produced" -gt 0 ] && [ "$committed" -gt 0 ] || die "Kafka probe returned no offsets"
  echo "$lag $uncommitted"
  exit 0
fi

if [ -n "${CH_PODS:-}" ]; then read -r -a ch_pods <<<"$CH_PODS"; else
  mapfile -t ch_pods < <(kc get pods -l "clickhouse.altinity.com/chi=$CHI_NAME,clickhouse.altinity.com/replica=0" \
    --sort-by='.metadata.labels.clickhouse\.altinity\.com/shard' -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
fi
[ "${#ch_pods[@]}" -ge 2 ] || die "expected one ClickHouse pod per shard (>= 2), found ${#ch_pods[@]}; set CH_PODS"
say "kafka probe pod $kafka_pod; ClickHouse shard pods: ${ch_pods[*]}; window ${WINDOW}s every ${INTERVAL}s; target $RATE/s"
ch_pw=$(kc get secret "$CH_SECRET" -o jsonpath='{.data.admin-password}' | base64 -d)
[ -n "$ch_pw" ] || die "no admin-password in secret $CH_SECRET"

if [ "$NOWAIT" != 1 ]; then
  running=$(kc get pods -l app.kubernetes.io/component=loadgen --field-selector=status.phase=Running -o name 2>/dev/null | wc -l)
  [ "$running" -gt 0 ] || say "WARNING: no loadgen pods running; measuring whatever is flowing (--no-wait-loadgen silences this)"
fi

printf 't\tproduced\tcommitted\tlag\tuncommitted' > "$RESULTS_DIR/samples.tsv"
for i in "${!ch_pods[@]}"; do printf '\tshard%d' "$i" >> "$RESULTS_DIR/samples.tsv"; done; echo >> "$RESULTS_DIR/samples.tsv"
printf 't\tcomponent\tpod\tcpu_m\tmem_mi\n' > "$RESULTS_DIR/cpu.tsv"
cat >"$RESULTS_DIR/params.txt" <<P
target=$RATE window=$WINDOW interval=$INTERVAL tail=$TAIL ns=$NS release=$RELEASE context=${KUBE_CONTEXT:-current}
start=$(date -u +%FT%TZ) kafka_probe=$kafka_pod ch_pods=${ch_pods[*]}
P
kc get pods -o wide >"$RESULTS_DIR/pods-start.txt"
kc top node >"$RESULTS_DIR/nodes-top-start.txt" 2>&1 || true

# ---- sampling ---------------------------------------------------------------------------------
steal_discover "$RESULTS_DIR" 2>>"$LOG" || say "WARNING: cannot list nodes: no steal data"
t0=$(date +%s); end=$((t0 + WINDOW)); next=$t0; n=0
while :; do
  t=$(date +%s)
  [ ! -f "$RESULTS_DIR/steal-nodes.tsv" ] || steal_sample "$RESULTS_DIR" "$t"
  if probe=$(kafka_probe "$KAFKA_TOPIC" | parse_probe) && [ -n "$probe" ]; then
    counts=""; ok=1
    for p in "${ch_pods[@]}"; do c=$(ch_count "$p" 2>>"$LOG") && [[ $c =~ ^[0-9]+$ ]] || { ok=0; break; }; counts="$counts"$'\t'"$c"; done
    if [ $ok = 1 ]; then
      printf '%s\t%s%s\n' "$t" "$probe" "$counts" >> "$RESULTS_DIR/samples.tsv"
      top_sample "$t" >> "$RESULTS_DIR/cpu.tsv" || true
      n=$((n + 1)); [ $((n % 4)) -eq 1 ] && say "sample $n: ${probe//$'\t'/ } |${counts//$'\t'/ }"
    else say "sample skipped: ClickHouse count failed (see $LOG)"; fi
  else say "sample skipped: Kafka probe failed (see kafka.err)"; fi
  [ "$t" -ge "$end" ] && break
  next=$((next + INTERVAL)); now=$(date +%s); [ "$next" -gt "$now" ] && sleep $((next - now))
done
t1=$(date +%s)

# ---- the end-of-run evidence ------------------------------------------------------------------
{ echo "# stored rows per minute of time_received (sanzu.flows, both shards)"
  kc exec "${ch_pods[0]}" -c clickhouse -- clickhouse-client --user "$CH_USER" --password "$ch_pw" -q \
    "SELECT toStartOfMinute(time_received) AS minute, count() AS rows, round(count()/60) AS per_s FROM sanzu.flows WHERE time_received >= toDateTime($t0) - 60 GROUP BY minute ORDER BY minute FORMAT TSVWithNames"
} >"$RESULTS_DIR/stored-per-minute.tsv" 2>>"$LOG" || say "per-minute query failed"
kc get pods -o wide >"$RESULTS_DIR/pods-end.txt"
kc get pods -o custom-columns='POD:.metadata.name,RESTARTS:.status.containerStatuses[*].restartCount,REASON:.status.containerStatuses[*].lastState.terminated.reason' >"$RESULTS_DIR/restarts.txt"
kc get job "$LOADGEN_JOB" -o jsonpath='{.status}' >"$RESULTS_DIR/loadgen-job-status.json" 2>/dev/null || true
kc logs -l app.kubernetes.io/component=connect --prefix --tail=-1 --since="$((t1 - t0 + 120))s" 2>/dev/null | grep -c "claim is waiting" >"$RESULTS_DIR/connect-claim-waiting.count" || true
kc top node >"$RESULTS_DIR/nodes-top-end.txt" 2>&1 || true
echo "end=$(date -u +%FT%TZ)" >>"$RESULTS_DIR/params.txt"

say "results in $RESULTS_DIR"
set +e
python3 -I "$K8S_DIR/summarize.py" "$RESULTS_DIR" --target "$RATE" --tail "$TAIL" \
  --steal-max "$STEAL_MAX_PCT" --interval "$INTERVAL" | tee -a "$LOG"
rc=${PIPESTATUS[0]}
echo "restarts: $(awk 'NR>1 && $2 ~ /[1-9]/' "$RESULTS_DIR/restarts.txt" | wc -l) pod(s) restarted (restarts.txt); 'claim is waiting' lines: $(cat "$RESULTS_DIR/connect-claim-waiting.count" 2>/dev/null || echo ?)" | tee -a "$LOG"
exit "$rc"
