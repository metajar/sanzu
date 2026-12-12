#!/usr/bin/env bash
# R7 failover: delete the goflow2 pod on the node that announces the VIP; record VIP MAC changes,
# MetalLB events and generator exits (restarted at once, logged). Output: $D/failover-<run>.log
D=$(dirname "$0"); RUN=${1:-1}; OUT=$D/failover-$RUN.log; : > $OUT
ts() { date -u +%T.%N | cut -c1-12; }
vmac=$(ip neigh show 192.168.1.240 | awk '{print $5}'); node=""
for pair in k8s-cp-1=192.168.1.24 k8s-worker-1=192.168.1.115 k8s-worker-2=192.168.1.180; do ping -c1 -W1 ${pair#*=} >/dev/null 2>&1; [ "$(ip neigh show ${pair#*=} | awk '{print $5}')" = "$vmac" ] && node=${pair%%=*}; done
l2=$(kubectl get servicel2statuses -n metallb-system -o jsonpath='{range .items[?(@.status.serviceName=="sanzu-goflow2")]}{.status.node}{end}')
[ "$node" = "$l2" ] || { echo "VIP MAC says $node, ServiceL2Status says $l2: stop"; exit 1; }
pod=$(kubectl -n sanzu get pods -l app.kubernetes.io/component=goflow2 -o wide --no-headers | awk -v n="$node" '$7==n{print $1}' | head -1)
echo "$(ts) announcing node $node, goflow2 pod there $pod, VIP MAC $(ip neigh show 192.168.1.240 | awk '{print $5}')" | tee -a $OUT
[ -n "$pod" ] || { echo "no pod on the announcing node"; exit 1; }
( last=""; end=$((SECONDS+150)); while [ $SECONDS -lt $end ]; do m=$(ip neigh show 192.168.1.240 | awk '{print $5}'); [ "$m" != "$last" ] && echo "$(ts) VIP MAC $m" >> $OUT; last=$m; sleep 0.2; done ) &
( end=$((SECONDS+150)); while [ $SECONDS -lt $end ]; do for g in sanzu-k3s-gen-vip-1 sanzu-k3s-gen-vip-2; do s=$(docker inspect -f '{{.State.Running}}' $g); if [ "$s" != true ]; then echo "$(ts) $g exited (code $(docker inspect -f '{{.State.ExitCode}}' $g)); docker start" >> $OUT; docker start $g >/dev/null; echo "$(date -u +%FT%TZ) docker start $g (R7 failover run $RUN: exited on the pod delete)" >> $D/generator-restarts.log; fi; done; sleep 0.5; done ) &
( kubectl -n sanzu get events --field-selector involvedObject.name=sanzu-goflow2 --watch-only -o custom-columns=R:.reason,M:.message --no-headers 2>/dev/null | while read -r l; do echo "$(ts) event $l" >> $OUT; done ) & EVP=$!
sleep 3
echo "$(ts) DELETE pod $pod" | tee -a $OUT
kubectl -n sanzu delete pod $pod --wait=false >/dev/null
wait %1 %2 2>/dev/null; kill $EVP 2>/dev/null; pkill -P $EVP 2>/dev/null
echo "$(ts) end; goflow2 pods: $(kubectl -n sanzu get pods -l app.kubernetes.io/component=goflow2 -o wide --no-headers | awk '{print $1"@"$7"("$2")"}' | tr '\n' ' ')" | tee -a $OUT
cat $OUT
