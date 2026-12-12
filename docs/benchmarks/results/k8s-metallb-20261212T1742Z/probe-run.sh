#!/usr/bin/env bash
# R7: router-like probe through the VIP while the goflow2 pod on the announcing node is deleted.
D=$(dirname "$0"); RUN=$1
python3 -I $D/probe.py 192.168.1.240 200 $D/probe-$RUN.log > $D/probe-$RUN.out 2>&1 &
PP=$!; sleep 27
"$D/failover.sh" $RUN-move > /dev/null 2>&1
wait $PP; cat $D/probe-$RUN.out; sleep 20
cd <dir of the upgrade guide step 1 helpers> && . step1.sh >/dev/null 2>&1
chq chi-sanzu-sanzu-0-0-0 "SELECT src_port, count(), groupUniqArray(toString(exporter_address)) FROM sanzu.flows WHERE src_as = 64999 AND time_received > now() - INTERVAL 6 MINUTE GROUP BY src_port ORDER BY src_port" > $D/probe-$RUN-rows.tsv
python3 -I - $D/probe-$RUN.log $D/probe-$RUN-rows.tsv $D/failover-$RUN-move.log <<'PY'
import sys
sent={int(a):float(b) for a,b in (l.split() for l in open(sys.argv[1]))}
got={}; addrs=set()
for l in open(sys.argv[2]):
    p,c,a=l.rstrip('\n').split('\t'); got[int(p)]=int(c); addrs.add(a)
n=len(sent); miss=sorted(set(sent)-set(got)); dup=[p for p,c in got.items() if c!=8]
print(f"packets sent {n}, received {len(got)}, missing {len(miss)} ({len(miss)*8} flows), not 8 rows: {dup[:5]}, exporter addresses {addrs}")
runs=[]; 
for m in miss:
    if runs and m==runs[-1][1]+1: runs[-1][1]=m
    else: runs.append([m,m])
import time
for a,b in runs: print(f"  lost seq {a}-{b}: {time.strftime('%H:%M:%S',time.gmtime(sent[a]))}{sent[a]%1:.3f}".replace('0.','.')+f" .. {time.strftime('%H:%M:%S',time.gmtime(sent[b]))}{sent[b]%1:.3f}".replace('0.','.')+f" = {sent[b]-sent[a]+0.05:.2f} s")
PY
grep -E "announcing|DELETE|VIP MAC|exited|end;" $D/failover-$RUN-move.log
