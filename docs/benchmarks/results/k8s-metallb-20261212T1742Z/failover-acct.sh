#!/usr/bin/env bash
# R7 failover with exact accounting: fresh generator counters, delete the goflow2 pod on the announcing node,
# then compare flows sent (NetFlow v5 bytes in each generator's netns) with flows stored in ClickHouse.
# Committed names: the deleted pod's log as failover-RUN-deleted-goflow2-pod.log, failover.sh's log as failover-RUN.log, this output as failover-RUN-acct.txt.
D=$(dirname "$0"); RUN=$1; G="sanzu-k3s-gen-vip-1 sanzu-k3s-gen-vip-2"; GL=$D/generator-restarts.log
ts() { date -u +%T.%N | cut -c1-12; }
docker stop $G >/dev/null; sleep 5
T0=$(date -u +'%F %T'); docker start $G >/dev/null; echo "$(date -u +%FT%TZ) docker stop+start $G (R7 run $RUN: fresh counters)" >> $GL
echo "T0 $T0 generators started"; sleep 30
node=$(kubectl get servicel2statuses -n metallb-system -o jsonpath='{range .items[?(@.status.serviceName=="sanzu-goflow2")]}{.status.node}{end}')
pod=$(kubectl -n sanzu get pods -l app.kubernetes.io/component=goflow2 -o wide --no-headers | awk -v n="$node" '$7==n{print $1}' | head -1)
kubectl -n sanzu logs -f $pod -c goflow2 --timestamps > $D/failover-$RUN-deleted-pod.log 2>&1 &
"$D/failover.sh" $RUN-move >/dev/null 2>&1
T1=$(date -u +'%F %T'); docker pause $G >/dev/null
sent=0; for g in $G; do p=$(docker inspect -f '{{.State.Pid}}' $g)
  dg=$(awk '/^Udp:/{n++; if(n==2) print $5}' /proc/$p/net/snmp); read txb txp < <(awk '/eth0:/{print $10, $11}' /proc/$p/net/dev)
  icmp=$(awk '/^Icmp:/{n++; if(n==2) print $5}' /proc/$p/net/snmp); udperr=$(awk '/^Udp:/{n++; if(n==2) print $7}' /proc/$p/net/snmp)
  other=$((txp-dg)); f=$(python3 -c "print(round(($txb - $other*42 - $dg*(42+24))/48))")
  echo "$g datagrams=$dg other_pkts=$other tx_bytes=$txb flows_sent~$f icmp_dest_unreach=$icmp udp_rcvbuf/err=$udperr"; sent=$((sent+f)); done
sleep 2; docker unpause $G >/dev/null; echo "T1 $T1 paused for counting, unpaused"
echo "flows sent (both) ~ $sent"
sleep 20
. "${STEP1:?set STEP1 to the upgrade guide step 1 helpers (defines chq)}" >/dev/null 2>&1
chq chi-sanzu-sanzu-0-0-0 "SELECT exporter_address, exporter_name, count() FROM sanzu.flows WHERE time_received BETWEEN toDateTime('$T0') - 1 AND toDateTime('$T1') + 1 GROUP BY 1,2"
