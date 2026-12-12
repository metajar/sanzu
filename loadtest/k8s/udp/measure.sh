#!/usr/bin/env bash
# Measure a running UDP load (udp/run.sh up) against the Sanzu release: over WINDOW seconds (default 900),
# every SAMPLE_INTERVAL seconds (default 30), record
#   senders     flows / datagrams / sendto errors sent, from each sender pod's /metrics (port 9102)
#   goflow2     per collector pod, from its /metrics (8080): decoded NetFlow v9/IPFIX data records, datagrams
#               received, goflow2_flow_dropped_packets_total, goflow2_kafka_dropped_flows_total,
#               goflow2_kafka_buffered_messages / _buffer_capacity_messages, decoder errors
#   kernel UDP  per collector pod, from the udp-metrics sidecar (9100): node_netstat_Udp(6)_RcvbufErrors, InDatagrams
#   Kafka       flows-raw log-end offsets (produced), group sanzu-connect committed offsets and lag   (as ../measure.sh)
#   ClickHouse  count() of sanzu.flows_local on replica 0 of each shard
#   CPU/memory  kubectl top pod per pod, grouped goflow2 / connect / clickhouse / keeper / kafka / udpgen
# then the per-minute stored rows, restarts, the collectors' error log lines, the exactly-once "claim is waiting"
# lines, and the verdict (summarize.py). Results: loadtest/k8s/udp/results/<stamp>/ (or RESULTS_DIR).
# Exit 0 PASS, 1 FAIL, 2 error.
#
#   RATE=50000 loadtest/k8s/udp/measure.sh [--window 900] [--interval 30] [--no-wait-loadgen]
#
# Reads the cluster only: get, `get --raw .../pods/<pod>:<port>/proxy/metrics` (needs the pods/proxy `get`
# permission; SCRAPE_CMD="<cmd>" replaces it by `<cmd> <pod> <port>` printing the metrics, e.g. a port-forward
# wrapper), exec of read-only Kafka tools, top, logs. Changes nothing. Knobs: ../lib.sh (NS RELEASE KUBE_CONTEXT
# RATE COLLECTOR_* UDPGEN_*), RESULTS_DIR, TAIL (600 s), CH_PODS="pod0 pod1", KAFKA_PROBE_POD.
set -euo pipefail
. "$(dirname "$0")/../lib.sh"
UDP_DIR=$K8S_DIR/udp
INTERVAL=${SAMPLE_INTERVAL:-30}; TAIL=${TAIL:-600}; NOWAIT=0
while [ $# -gt 0 ]; do
  case $1 in
    --window) WINDOW=$2; shift 2 ;;
    --interval) INTERVAL=$2; shift 2 ;;
    --no-wait-loadgen) NOWAIT=1; shift ;;
    -h|--help) sed -n '2,23p' "$0"; exit 0 ;;
    *) die "unknown argument $1" ;;
  esac
done
RESULTS_DIR=${RESULTS_DIR:-$UDP_DIR/results/$(stamp)}
mkdir -p "$RESULTS_DIR"
LOG=$RESULTS_DIR/measure.log
say() { echo "$(date -u +%H:%M:%S) $*" | tee -a "$LOG" >&2; }
SENDER_SELECTOR=app.kubernetes.io/component=udpgen

# ---- discovery --------------------------------------------------------------------------------
kc get ns "$NS" >/dev/null || die "cannot reach namespace $NS (context '${KUBE_CONTEXT:-current}')"
kafka_pod=${KAFKA_PROBE_POD:-$(kc get pods -l "strimzi.io/cluster=$KAFKA_NAME,strimzi.io/kind=Kafka" \
  --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')}
[ -n "$kafka_pod" ] || die "no running Kafka broker pod (strimzi.io/cluster=$KAFKA_NAME)"
if [ -n "${CH_PODS:-}" ]; then read -r -a ch_pods <<<"$CH_PODS"; else
  mapfile -t ch_pods < <(kc get pods -l "clickhouse.altinity.com/chi=$CHI_NAME,clickhouse.altinity.com/replica=0" \
    --sort-by='.metadata.labels.clickhouse\.altinity\.com/shard' -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
fi
[ "${#ch_pods[@]}" -ge 2 ] || die "expected one ClickHouse pod per shard (>= 2), found ${#ch_pods[@]}; set CH_PODS"
list_pods() { kc get pods -l "$1" --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>>"$LOG"; }
mapfile -t col_pods < <(list_pods "$COLLECTOR_SELECTOR")
[ "${#col_pods[@]}" -ge 1 ] || die "no running collector pods ($COLLECTOR_SELECTOR)"
say "kafka probe pod $kafka_pod; ClickHouse shard pods: ${ch_pods[*]}; collectors: ${col_pods[*]}; window ${WINDOW}s every ${INTERVAL}s; target $RATE/s"
ch_pw=$(kc get secret "$CH_SECRET" -o jsonpath='{.data.admin-password}' | base64 -d)
[ -n "$ch_pw" ] || die "no admin-password in secret $CH_SECRET"

# ---- Kafka client config inside the probe pod (CA + the Connect user's SCRAM login; removed on exit) ----
# (the same probe as ../measure.sh)
bootstrap="$KAFKA_NAME-kafka-bootstrap.$NS.svc:9093"
kpw=$(kc get secret "$KAFKA_CONSUMER_USER" -o jsonpath='{.data.password}' | base64 -d)
kca=$(kc get secret "$KAFKA_NAME-cluster-ca-cert" -o jsonpath='{.data.ca\.crt}' | base64 -d)
KDIR=/tmp/sanzu-measure.$$
tmp=$(mktemp -d)
# shellcheck disable=SC2329  # runs from the EXIT trap
cleanup() { kc exec "$kafka_pod" -- rm -rf "$KDIR" >/dev/null 2>&1 || true; rm -rf "$tmp"; }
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
parse_probe() {   # stdin: kafka_probe output -> "produced committed lag uncommitted"
  awk -v topic="$KAFKA_TOPIC" '
    /^#offsets/ {mode=1; next}  /^#group/ {mode=2; next}
    mode==1 { n=split($0,a,":"); if (n==3 && a[1]==topic) {p+=a[3]; parts++} }
    mode==2 && $2==topic && $3 ~ /^[0-9]+$/ { if ($4 ~ /^[0-9]+$/) {c+=$4; l+=$6; got++} }
    END { printf "%.0f\t%.0f\t%.0f\t%d\n", p, c, l, parts-got }'
}
ch_count() { kc exec "$1" -c clickhouse -- clickhouse-client --user "$CH_USER" --password "$ch_pw" -q "SELECT count() FROM sanzu.flows_local"; }

# ---- metrics scraping (pod proxy of the API server, or SCRAPE_CMD) -------------------------------
scrape() {   # pod port -> the pod's /metrics on stdout
  if [ -n "$SCRAPE_CMD" ]; then $SCRAPE_CMD "$1" "$2"; else kc get --raw "/api/v1/namespaces/$NS/pods/$1:$2/proxy/metrics"; fi
}
# "NA" when a series is absent, so that "0" always means "scraped, zero" (summarize.py reads NA as not available)
numz() { case $1 in ""|NA) echo 0 ;; *) echo "$1" ;; esac; }
parse_sender() {   # -> flows packets errors behind
  awk '/^sanzu_udpgen_flows_sent_total /{f=$2; s=1} /^sanzu_udpgen_packets_sent_total /{p=$2}
       /^sanzu_udpgen_send_errors_total /{e=$2} /^sanzu_udpgen_flows_behind_total /{b=$2}
       END { if (!s) exit 1; printf "%.0f\t%.0f\t%.0f\t%.0f\n", f, p, e, b }'
}
parse_goflow() {   # -> decoded rx_packets dropped_pkts kafka_dropped buffered buffer_cap decoder_errors
  awk '
    /^goflow2_flow_process_nf_flowset_records_total\{/ && /type="DataFlowSet"/ {dec+=$NF; ok=1}
    /^goflow2_flow_traffic_packets_total\{/ {rx+=$NF}
    /^goflow2_flow_dropped_packets_total\{/ {dp+=$NF}
    /^goflow2_kafka_dropped_flows_total/ {kd+=$NF; kds=1}
    /^goflow2_kafka_buffered_messages/ {buf=$NF; bs=1}
    /^goflow2_kafka_buffer_capacity_messages/ {cap=$NF}
    /^goflow2_flow_decoder_error_total\{/ {de+=$NF}
    END { if (!ok && !rx) exit 1
          printf "%.0f\t%.0f\t%.0f\t%s\t%s\t%s\t%.0f\n", dec, rx, dp, (kds ? sprintf("%.0f", kd) : "NA"), (bs ? sprintf("%.0f", buf) : "NA"), (bs ? sprintf("%.0f", cap) : "NA"), de }'
}
parse_udp() {   # -> rcvbuf_errors udp_in
  awk '/^node_netstat_Udp6?_RcvbufErrors /{r+=$2; s=1} /^node_netstat_Udp6?_InDatagrams /{i+=$2}
       END { if (!s) exit 1; printf "%.0f\t%.0f\n", r, i }'
}

top_sample() {   # t component pod cpu_m mem_mi
  local t=$1
  kc top pod --no-headers 2>>"$LOG" | awk -v t="$t" -v f="$FULLNAME" -v k="$KAFKA_NAME" '
    function mi(s,  v) { v=s+0; if (s ~ /Gi$/) return v*1024; if (s ~ /Ki$/) return v/1024; if (s ~ /Mi$/) return v; return v/1048576 }
    { n=$1; c="other"
      if (n ~ ("^" f "-connect-")) c="connect"
      else if (n ~ ("^" f "-goflow2-")) c="goflow2"
      else if (n ~ /^chi-/) c="clickhouse"
      else if (n ~ /^chk-/ || n ~ /keeper/) c="keeper"
      else if (n ~ ("^" k "-")) c=(n ~ /entity-operator|exporter/ ? "kafka-ops" : "kafka")
      else if (n ~ /udpgen/) c="udpgen"
      cpu=$2; sub(/m$/,"",cpu)
      printf "%s\t%s\t%s\t%d\t%d\n", t, c, n, cpu, mi($3) }'
}

if [ "$NOWAIT" != 1 ]; then
  running=$(kc get pods -l "$SENDER_SELECTOR" --field-selector=status.phase=Running -o name 2>/dev/null | wc -l)
  [ "$running" -gt 0 ] || say "WARNING: no udpgen pods running; measuring whatever is flowing (--no-wait-loadgen silences this)"
fi

printf 't\tsent\tsent_pkts\tsend_err\tbehind\tsenders\tdecoded\tdropped_pkts\tkafka_dropped\trcvbuf_err\tproduced\tcommitted\tlag\tuncommitted' > "$RESULTS_DIR/samples.tsv"
for i in "${!ch_pods[@]}"; do printf '\tshard%d' "$i" >> "$RESULTS_DIR/samples.tsv"; done; echo >> "$RESULTS_DIR/samples.tsv"
printf 't\tpod\tflows\tpackets\terrors\tbehind\n' > "$RESULTS_DIR/sender.tsv"
printf 't\tpod\tdecoded\trx_packets\tdropped_pkts\tkafka_dropped\tbuffered\tbuffer_cap\tdecoder_errors\trcvbuf_errors\tudp_in\n' > "$RESULTS_DIR/collector.tsv"
printf 't\tcomponent\tpod\tcpu_m\tmem_mi\n' > "$RESULTS_DIR/cpu.tsv"
cat >"$RESULTS_DIR/params.txt" <<P
target=$RATE window=$WINDOW interval=$INTERVAL tail=$TAIL ns=$NS release=$RELEASE context=${KUBE_CONTEXT:-current} metrics_via=${SCRAPE_CMD:-apiserver-pod-proxy}
start=$(date -u +%FT%TZ) kafka_probe=$kafka_pod ch_pods=${ch_pods[*]} collectors=${col_pods[*]}
P
# what the collectors run (image and flags: the producer settings under test)
kc get pods -l "$COLLECTOR_SELECTOR" -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.nodeName}{" "}{.spec.containers[0].image}{"\n  "}{.spec.containers[0].args}{"\n"}{end}' >"$RESULTS_DIR/collector-spec.txt" 2>>"$LOG" || true
kc get pods -o wide >"$RESULTS_DIR/pods-start.txt"
kc top node >"$RESULTS_DIR/nodes-top-start.txt" 2>&1 || true

# ---- sampling ---------------------------------------------------------------------------------
t0=$(date +%s); end=$((t0 + WINDOW)); next=$t0; n=0; warned_k=0
while :; do
  t=$(date +%s)
  mapfile -t snd_pods < <(list_pods "$SENDER_SELECTOR")
  mapfile -t col_pods < <(list_pods "$COLLECTOR_SELECTOR")
  # every scrape of this sample in parallel, so that they describe the same few seconds
  for p in "${snd_pods[@]}"; do [ -n "$p" ] && { scrape "$p" "$UDPGEN_METRICS_PORT" >"$tmp/s.$p" 2>>"$LOG" || rm -f "$tmp/s.$p"; } & done
  for p in "${col_pods[@]}"; do
    [ -n "$p" ] || continue
    { scrape "$p" "$COLLECTOR_METRICS_PORT" >"$tmp/g.$p" 2>>"$LOG" || rm -f "$tmp/g.$p"; } &
    [ -n "$COLLECTOR_UDP_PORT" ] && { scrape "$p" "$COLLECTOR_UDP_PORT" >"$tmp/u.$p" 2>>"$LOG" || rm -f "$tmp/u.$p"; } &
  done
  wait
  s_flows=0; s_pkts=0; s_err=0; s_beh=0; s_n=0
  for p in "${snd_pods[@]}"; do
    [ -s "$tmp/s.$p" ] || continue
    if row=$(parse_sender <"$tmp/s.$p"); then
      printf '%s\t%s\t%s\n' "$t" "$p" "$row" >> "$RESULTS_DIR/sender.tsv"
      IFS=$'\t' read -r a b c d <<<"$row"; s_flows=$((s_flows + a)); s_pkts=$((s_pkts + b)); s_err=$((s_err + c)); s_beh=$((s_beh + d)); s_n=$((s_n + 1))
    fi
  done
  g_dec=0; g_dp=0; g_kd=0; g_rcv=0
  for p in "${col_pods[@]}"; do
    [ -s "$tmp/g.$p" ] || continue
    grow=$(parse_goflow <"$tmp/g.$p") || { say "no goflow2 flow counters from $p"; continue; }
    urow=$'NA\tNA'; [ -s "$tmp/u.$p" ] && urow=$(parse_udp <"$tmp/u.$p" || printf 'NA\tNA')
    printf '%s\t%s\t%s\t%s\n' "$t" "$p" "$grow" "$urow" >> "$RESULTS_DIR/collector.tsv"
    IFS=$'\t' read -r a _ b c _ <<<"$grow"; g_dec=$((g_dec + a)); g_dp=$((g_dp + b)); g_kd=$((g_kd + $(numz "$c")))
    [ "$c" = NA ] && [ $warned_k = 0 ] && { say "WARNING: $p has no goflow2_kafka_dropped_flows_total: not the Sanzu goflow2 build (images.goflow2)?"; warned_k=1; }
    IFS=$'\t' read -r r _ <<<"$urow"; g_rcv=$((g_rcv + $(numz "$r")))
  done
  rm -f "$tmp"/s.* "$tmp"/g.* "$tmp"/u.*
  if probe=$(kafka_probe "$KAFKA_TOPIC" | parse_probe) && [ -n "$probe" ]; then
    counts=""; ok=1
    for p in "${ch_pods[@]}"; do c=$(ch_count "$p" 2>>"$LOG") && [[ $c =~ ^[0-9]+$ ]] || { ok=0; break; }; counts="$counts"$'\t'"$c"; done
    if [ $ok = 1 ]; then
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s%s\n' "$t" "$s_flows" "$s_pkts" "$s_err" "$s_beh" "$s_n" "$g_dec" "$g_dp" "$g_kd" "$g_rcv" "$probe" "$counts" >> "$RESULTS_DIR/samples.tsv"
      top_sample "$t" >> "$RESULTS_DIR/cpu.tsv" || true
      n=$((n + 1)); [ $((n % 4)) -eq 1 ] && say "sample $n: sent $s_flows ($s_n pods) decoded $g_dec dropped_pkts $g_dp kafka_dropped $g_kd rcvbuf $g_rcv | kafka ${probe//$'\t'/ } |${counts//$'\t'/ }"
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
kc get job "$UDPGEN_JOB" -o jsonpath='{.status}' >"$RESULTS_DIR/udpgen-job-status.json" 2>/dev/null || true
kc logs -l "$SENDER_SELECTOR" --prefix --tail=2 >"$RESULTS_DIR/senders-end.txt" 2>/dev/null || true
kc logs -l "$COLLECTOR_SELECTOR" -c goflow2 --prefix --tail=-1 --since="$((t1 - t0 + 120))s" >"$RESULTS_DIR/collector-logs.txt" 2>/dev/null || true
grep -c -i -E "Failed to produce|transport error|error" "$RESULTS_DIR/collector-logs.txt" >"$RESULTS_DIR/collector-error-lines.count" || true
kc logs -l app.kubernetes.io/component=connect --prefix --tail=-1 --since="$((t1 - t0 + 120))s" 2>/dev/null | grep -c "claim is waiting" >"$RESULTS_DIR/connect-claim-waiting.count" || true
kc top node >"$RESULTS_DIR/nodes-top-end.txt" 2>&1 || true
echo "end=$(date -u +%FT%TZ)" >>"$RESULTS_DIR/params.txt"

say "results in $RESULTS_DIR"
set +e
python3 -I "$UDP_DIR/summarize.py" "$RESULTS_DIR" --target "$RATE" --tail "$TAIL" | tee -a "$LOG"
rc=${PIPESTATUS[0]}
echo "restarts: $(awk 'NR>1 && $2 ~ /[1-9]/' "$RESULTS_DIR/restarts.txt" | wc -l) pod(s) restarted (restarts.txt); collector log error lines: $(cat "$RESULTS_DIR/collector-error-lines.count" 2>/dev/null || echo ?); 'claim is waiting' lines: $(cat "$RESULTS_DIR/connect-claim-waiting.count" 2>/dev/null || echo ?)" | tee -a "$LOG"
exit "$rc"
