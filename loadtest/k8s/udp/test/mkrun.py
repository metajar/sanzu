#!/usr/bin/env python3
"""Synthetic measure.sh result directories for selftest.sh: mkrun.py DIR SCENARIO.
Scenarios (50,000 flows/s target, 31 samples 30 s apart, 25 sender pods, 3 collector pods):
  pass      everything at 50k, no drops
  producer  goflow2's Kafka producer caps at 30k flows/s: its buffer fills, the UDP queue drops, decode stalls
  udploss   the kernel drops 40% of the datagrams (receive buffer full), producer buffer empty, no queue drops
  decode    decode caps at 30k flows/s: queue drops, producer buffer empty
  sender    the senders only manage 30k flows/s
  connect   everything up to Kafka at 50k, Connect consumes 40k/s (lag grows)
  clickhouse Connect consumes 50k/s but ClickHouse stores 40k/s
"""
import sys

d, sc = sys.argv[1], sys.argv[2]
N, DT, T0, RATE = 31, 30, 1_800_000_000, 50000
sent_r = 30000 if sc == "sender" else RATE
dec_r = {"producer": 30000, "udploss": 30000, "decode": 30000}.get(sc, sent_r)
prod_r = dec_r
cons_r = 40000 if sc == "connect" else prod_r
stored_r = 40000 if sc == "clickhouse" else cons_r
with open(d + "/samples.tsv", "w") as f:
    f.write("t\tsent\tsent_pkts\tsend_err\tbehind\tsenders\tdecoded\tdropped_pkts\tkafka_dropped\trcvbuf_err\tproduced\tcommitted\tlag\tuncommitted\tshard0\tshard1\n")
    for i in range(N):
        t = T0 + i * DT
        prod = 1_000_000 + prod_r * DT * i
        com = 1_000_000 + cons_r * DT * i
        st = 500_000 + stored_r * DT * i
        f.write("%d\t%d\t%d\t0\t0\t25\t0\t0\t0\t0\t%d\t%d\t%d\t0\t%d\t%d\n" % (
            t, sent_r * DT * i, sent_r * DT * i // 28, prod, com, prod - com, st // 2, st - st // 2))
with open(d + "/sender.tsv", "w") as f:
    f.write("t\tpod\tflows\tpackets\terrors\tbehind\n")
    for i in range(N):
        for p in range(25):
            fl = sent_r // 25 * DT * i
            f.write("%d\tsanzu-udpgen-%d-x\t%d\t%d\t0\t0\n" % (T0 + i * DT, p, fl, fl // 28))
with open(d + "/collector.tsv", "w") as f:
    f.write("t\tpod\tdecoded\trx_packets\tdropped_pkts\tkafka_dropped\tbuffered\tbuffer_cap\tdecoder_errors\trcvbuf_errors\tudp_in\n")
    for i in range(N):
        for c in range(3):
            share = DT * i / 3
            sent_c = sent_r * share
            dec = dec_r * share
            rx_pkts = sent_c / 28
            qdrop = (sent_c - dec) / 28 if sc in ("producer", "decode") else 0
            rcv = (sent_c - dec) / 28 if sc == "udploss" else 0
            buf = 100000 if sc == "producer" and i > 2 else (300 if i else 0)
            f.write("%d\tsanzu-goflow2-abc-%d\t%d\t%d\t%d\t0\t%d\t100000\t0\t%d\t%d\n" % (
                T0 + i * DT, c, dec, rx_pkts - rcv, qdrop, buf, rcv, rx_pkts - rcv))
with open(d + "/cpu.tsv", "w") as f:
    f.write("t\tcomponent\tpod\tcpu_m\tmem_mi\n")
    for c in range(3):
        f.write("%d\tgoflow2\tsanzu-goflow2-abc-%d\t%d\t120\n" % (T0, c, 900 + 100 * c))
    f.write("%d\tconnect\tsanzu-connect-1\t4000\t900\n%d\tudpgen\tsanzu-udpgen-0-x\t70\t30\n" % (T0, T0))
