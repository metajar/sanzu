#!/usr/bin/env bash
# Read-only re-query, 2026-12-13, of the R7 (and R4) figures that were first seen only on the console on 2026-12-12.
# Writes requery-20261213.txt next to this script and rewrites probe-N-stored.tsv bounded to each probe run's window.
# Needs: STEP1 = a file with the upgrade guide's step 1 helpers (it defines chq), and Prometheus on localhost:19090
# (kubectl -n monitoring port-forward svc/kube-prometheus-stack-prometheus 19090:9090).
# Lab-specific: addresses, windows and names are hard-coded.
set -u
D=$(cd "$(dirname "$0")" && pwd)
. "${STEP1:?set STEP1 to the guide step 1 helpers}" >/dev/null 2>&1
OUT=$D/requery-20261213.txt; P=http://localhost:19090
q() { echo "-- $1"; chq chi-sanzu-sanzu-0-0-0 "$1"; echo; }
prom() { # prom LABEL QUERY UNIX_TIME
  echo "-- PromQL at $(date -u -d @"$3" +%T) UTC: $2"
  curl -s "$P/api/v1/query" --data-urlencode "query=$2" --data-urlencode "time=$3" | python3 -I -c '
import json,sys
r=json.load(sys.stdin)["data"]["result"]
print("\n".join("   " + json.dumps(x["metric"]) + " " + x["value"][1] for x in r) or "   (no series)")'
  echo; }
t() { date -u -d "2026-12-12 $1" +%s; }
{
echo "# R7/R4 re-query, run $(date -u +%FT%TZ) (read-only)"; echo
echo "## (a)(d) attribution: every flow stored 17:45:08-18:15:00 (the switch to the VIP until the audit)"
q "SELECT exporter_address, exporter_name, count() AS flows, isIPAddressInRange(IPv6NumToString(exporter_address), '::ffff:10.42.0.0/112') OR isIPAddressInRange(IPv6NumToString(exporter_address), '::ffff:10.43.0.0/112') AS cluster_cidr FROM sanzu.flows WHERE time_received BETWEEN '2026-12-12 17:45:08' AND '2026-12-12 18:15:00' GROUP BY 1,2,4 FORMAT TSVWithNames"
echo "## Run 2 stored (window T0-1 .. T1+1 of failover-acct.sh; T0 17:51:26, T1 17:54:28)"
q "SELECT exporter_address, exporter_name, count() FROM sanzu.flows WHERE time_received BETWEEN toDateTime('2026-12-12 17:51:26') - 1 AND toDateTime('2026-12-12 17:54:28') + 1 GROUP BY 1,2"
echo "## Run 3 stored (T0 17:55:15, T1 17:58:16)"
q "SELECT exporter_address, exporter_name, count() FROM sanzu.flows WHERE time_received BETWEEN toDateTime('2026-12-12 17:55:15') - 1 AND toDateTime('2026-12-12 17:58:16') + 1 GROUP BY 1,2"
echo "## Run 3 stall: generator flows (not the probe) stored per 15 s, 17:55:00-18:01:30"
echo "## (generators exited and restarted 17:55:50; stopped 17:59:40; started 18:00:26; see generator-restarts.log)"
q "SELECT toStartOfInterval(time_received, INTERVAL 15 SECOND) AS t, count() FROM sanzu.flows WHERE time_received BETWEEN '2026-12-12 17:55:00' AND '2026-12-12 18:01:30' AND src_as != 64999 GROUP BY t ORDER BY t WITH FILL FROM toDateTime('2026-12-12 17:55:00') TO toDateTime('2026-12-12 18:01:30') STEP 15"
echo "## Probe runs 4-6: rows per packet, bounded to each run's first and last send time (probe-N.out) + 3 s"
for n in 4 5 6; do
  read -r a b < <(sed -E 's/.* ([0-9]+)\.[0-9]+-([0-9]+)\.[0-9]+$/\1 \2/' "$D/probe-$n.out"); b=$((b + 3))
  chq chi-sanzu-sanzu-0-0-0 "SELECT src_port, count(), groupUniqArray(toString(exporter_address)) FROM sanzu.flows WHERE src_as = 64999 AND time_received BETWEEN toDateTime($a) AND toDateTime($b) GROUP BY src_port ORDER BY src_port" > "$D/probe-$n-stored.tsv"
  echo "run $n window $a..$b: packets stored $(wc -l < "$D/probe-$n-stored.tsv"), packets with other than 8 rows $(awk -F'\t' '$2 != 8' "$D/probe-$n-stored.tsv" | wc -l), exporter addresses: $(cut -f3 "$D/probe-$n-stored.tsv" | sort -u | tr '\n' ' ')"
done; echo
E=$(t 18:15:00); W=$((E - $(t 17:45:08)))
echo "## (b) alerts 17:45:08-18:15:00 (Prometheus)"
prom x "max_over_time(sanzu_exporter_unknown_flows{cluster_address=\"1\"}[${W}s])" "$E"
prom x "max_over_time(ALERTS{alertname=~\"SanzuExporterClusterAddress|SanzuUnknownExporter|SanzuCollectorUdpLoss|SanzuCollectorKafkaShortfall\"}[${W}s])" "$E"
echo "## goflow2 drop counters during R7 (17:45:08-18:15:00): highest value of each pod's counter"
prom x "max_over_time(goflow2_kafka_dropped_flows_total[${W}s])" "$E"
prom x "max_over_time(goflow2_flow_dropped_packets_total[${W}s])" "$E"
echo "## Run 3 stall: packets each goflow2 pod received 17:56:00-17:59:40 (goflow2_flow_traffic_packets_total has a series per"
echo "## sending address only once a packet arrives; no series for a pod = it received none). zwd9s on k8s-worker-2 was behind the VIP."
prom x "sum by (pod) (increase(goflow2_flow_traffic_packets_total[220s]))" "$(t 17:59:40)"
prom x "count by (pod) (goflow2_flow_traffic_packets_total)" "$(t 17:59:40)"
prom x "min_over_time(up{job=\"goflow2\"}[220s])" "$(t 17:59:40)"
E4=$(t 17:22:08); W4=$((E4 - $(t 17:05:30)))
echo "## R4 (chaos drain + kafka-broker, 17:05:30-17:22:08): goflow2 drop counters, highest value of each pod's counter"
prom x "max_over_time(goflow2_kafka_dropped_flows_total[${W4}s])" "$E4"
prom x "max_over_time(goflow2_flow_dropped_packets_total[${W4}s])" "$E4"
} > "$OUT" 2>&1
cat "$OUT"
