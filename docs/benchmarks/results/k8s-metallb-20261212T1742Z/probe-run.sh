#!/usr/bin/env bash
# R7: router-like probe through the VIP while the goflow2 pod on the announcing node is deleted.
# Writes probe-RUN-sent.log (one line per packet: seq, unix send time), probe-RUN.out and probe-RUN-stored.tsv.
# The stored rows are queried for this run's own send window (first to last send + 3 s). The first version used a fixed
# "last 6 minutes" window, which also caught the previous run's packets; the committed tsvs were re-queried (requery.sh).
# failover.sh writes failover-RUN-move.log; it is committed as failover-RUN.log.
D=$(dirname "$0"); RUN=$1
python3 -I $D/probe.py 192.168.1.240 200 $D/probe-$RUN-sent.log > $D/probe-$RUN.out 2>&1 &
PP=$!; sleep 27
"$D/failover.sh" $RUN-move > /dev/null 2>&1
wait $PP; cat $D/probe-$RUN.out; sleep 20
. "${STEP1:?set STEP1 to the upgrade guide step 1 helpers (defines chq)}" >/dev/null 2>&1
A=$(awk 'NR==1{print int($2)}' $D/probe-$RUN-sent.log); B=$(awk 'END{print int($2)+3}' $D/probe-$RUN-sent.log)
chq chi-sanzu-sanzu-0-0-0 "SELECT src_port, count(), groupUniqArray(toString(exporter_address)) FROM sanzu.flows WHERE src_as = 64999 AND time_received BETWEEN toDateTime($A) AND toDateTime($B) GROUP BY src_port ORDER BY src_port" > $D/probe-$RUN-stored.tsv
python3 -I - $D/probe-$RUN-sent.log $D/probe-$RUN-stored.tsv $D/failover-$RUN-move.log <<'PY'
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
