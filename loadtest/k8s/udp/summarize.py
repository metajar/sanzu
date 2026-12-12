#!/usr/bin/env python3
"""Verdict for one udp/measure.sh run: PASS/FAIL against the target, and the first pipeline stage that
fell short. Reads <dir>/{samples,sender,collector,cpu}.tsv, writes summary.json and summary.txt, exits
0 PASS / 1 FAIL.

  summarize.py DIR --target 50000 [--ratio 0.98] [--tail 600] [--lag-slope-frac 0.005]
               [--udp-loss 0.001] [--buffer-frac 0.1]

samples.tsv  one row per sample: t, produced (sum of flows-raw log-end offsets), committed, lag,
             uncommitted, shard0 shard1 ... (count() of sanzu.flows_local per shard), as udp/../measure.sh
sender.tsv   t pod flows packets errors behind      (the sender pods' own counters)
collector.tsv t pod decoded rx_packets dropped_pkts kafka_dropped buffered buffer_cap decoder_errors
             rcvbuf_errors udp_in            (one row per goflow2 pod and sample; empty = not available)
cpu.tsv      t component pod cpu_m mem_mi

Counters are summed as deltas per pod; a value that goes down is a restart (the new value is added).

PASS needs ALL of
  sent             >= ratio x target over the window            (else the senders are the limit)
  goflow2 decoded  >= ratio x sent  (NetFlow v9/IPFIX data records, goflow2_flow_process_nf_flowset_records_total)
  produced         >= ratio x target  (flows-raw log-end offsets)
  drop counters    delta 0: goflow2_flow_dropped_packets_total and goflow2_kafka_dropped_flows_total
  kernel UDP loss  <= udp-loss of the datagrams (node_netstat_Udp_RcvbufErrors; the SanzuCollectorUdpLoss threshold)
  stored           >= ratio x target over the last --tail seconds (ClickHouse)
  consumer lag     not growing over the last --tail seconds
The first stage that falls short is named: sender, kernel/UDP, goflow2 decode, goflow2 Kafka producer,
Connect, ClickHouse. A shortfall at goflow2 is the producer's when it gave up on flows
(goflow2_kafka_dropped_flows_total > 0) or its buffer filled to --buffer-frac (goflow2_kafka_buffered_messages
/ goflow2_kafka_buffer_capacity_messages): the producer is slower than decoding, so the decode pipeline
stalls and the UDP queue then drops. With a drained buffer, queue drops are decode's; datagrams lost
only in the kernel (or between sender and socket) are kernel/UDP.
"""
import argparse
import csv
import json
import os
import statistics
import sys

ORDER = ["sender", "kernel/UDP", "goflow2 decode", "goflow2 Kafka producer", "Connect", "ClickHouse"]


def num(v):
    try:
        return float(v) if v not in ("", None, "NA") else None
    except ValueError:
        return None


def read(path):
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return [{k: (v if k in ("pod", "component") else num(v)) for k, v in r.items()} for r in csv.DictReader(f, delimiter="\t")]


def pod_delta(rows, col):
    """Sum over pods of the counter's growth between that pod's consecutive samples; a decrease is a
    restart (the new value counts). None if the column is empty everywhere."""
    last, total, seen = {}, 0.0, False
    for r in rows:
        v = r.get(col)
        if v is None:
            continue
        seen = True
        p = r["pod"]
        if p in last:
            total += v - last[p] if v >= last[p] else v
        last[p] = v
    return total if seen else None


def slope(ts, ys):
    n = len(ts)
    if n < 2:
        return 0.0
    mt, my = sum(ts) / n, sum(ys) / n
    den = sum((t - mt) ** 2 for t in ts)
    return sum((t - mt) * (y - my) for t, y in zip(ts, ys)) / den if den else 0.0


def rate(rows, key):
    if len(rows) < 2:
        return None
    dt = rows[-1]["t"] - rows[0]["t"]
    return (rows[-1][key] - rows[0][key]) / dt if dt > 0 else None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dir")
    ap.add_argument("--target", type=float, required=True)
    ap.add_argument("--ratio", type=float, default=0.98)
    ap.add_argument("--tail", type=float, default=600)
    ap.add_argument("--lag-slope-frac", type=float, default=0.005)
    ap.add_argument("--udp-loss", type=float, default=0.001)
    ap.add_argument("--buffer-frac", type=float, default=0.1)
    a = ap.parse_args()

    S = read(os.path.join(a.dir, "samples.tsv"))
    snd = read(os.path.join(a.dir, "sender.tsv"))
    col = read(os.path.join(a.dir, "collector.tsv"))
    if len(S) < 3:
        sys.exit("summarize: fewer than 3 samples in %s" % a.dir)
    for r in S:
        r["stored"] = sum(v for k, v in r.items() if k.startswith("shard") and v is not None)
    window = S[-1]["t"] - S[0]["t"]
    tail_rows = [r for r in S if r["t"] >= S[-1]["t"] - a.tail]
    notes = []
    if window < a.tail:
        notes.append("window %.0fs is shorter than the %.0fs tail: whole window used for the tail checks" % (window, a.tail))
        tail_rows = S
    need = a.ratio * a.target
    probs = []   # (stage, text)

    # ---- senders
    sent = pod_delta(snd, "flows") or 0.0
    sent_pkts = pod_delta(snd, "packets") or 0.0
    send_err = pod_delta(snd, "errors") or 0.0
    behind = pod_delta(snd, "behind") or 0.0
    sent_rate = sent / window if window > 0 else 0.0
    sender_pods = len({r["pod"] for r in snd})
    if sent_rate < need:
        probs.append(("sender", "senders sent %.0f flows/s < %.0f/s (%d sender pods answered; errors %d, flows skipped as too far behind %d)"
                      % (sent_rate, need, sender_pods, send_err, behind)))
    elif send_err > 0:
        probs.append(("sender", "%d sendto() errors at the senders" % send_err))

    # ---- collector
    dec = pod_delta(col, "decoded")
    rx = pod_delta(col, "rx_packets")
    qdrop = pod_delta(col, "dropped_pkts")
    kdrop = pod_delta(col, "kafka_dropped")
    derr = pod_delta(col, "decoder_errors")
    rcv = pod_delta(col, "rcvbuf_errors")
    udp_in = pod_delta(col, "udp_in")
    fracs = [r["buffered"] / r["buffer_cap"] for r in col if r.get("buffered") is not None and r.get("buffer_cap")]
    buf_frac = max(fracs) if fracs else 0.0
    buf_max = max([r["buffered"] for r in col if r.get("buffered") is not None] or [0])
    udp_ratio = (rcv / (rcv + udp_in)) if rcv is not None and udp_in is not None and rcv + udp_in > 0 else None
    if dec is None:
        probs.append(("goflow2 decode", "no goflow2 flow counters in collector.tsv (metrics unreachable?)"))
        dec = 0.0
    if rcv is None:
        notes.append("no kernel UDP counters (the udp-metrics sidecar is not deployed or not reachable): kernel loss not measured, only inferred from packets received vs sent")
    goflow_short = (dec < a.ratio * sent) or bool(qdrop) or bool(kdrop) or (udp_ratio is not None and udp_ratio > a.udp_loss)
    if sent > 0 and goflow_short:
        stage = None
        if kdrop or buf_frac >= a.buffer_frac:
            stage = "goflow2 Kafka producer"
        elif qdrop or derr:
            stage = "goflow2 decode"
        elif (udp_ratio is not None and udp_ratio > a.udp_loss) or (rx is not None and sent_pkts and rx < a.ratio * sent_pkts):
            stage = "kernel/UDP"
        else:
            stage = "goflow2 decode"
        why = ["decoded %.0f of %.0f sent flows (%.1f%%)" % (dec, sent, 100 * dec / sent)]
        if qdrop:
            why.append("goflow2_flow_dropped_packets_total +%.0f" % qdrop)
        if kdrop:
            why.append("goflow2_kafka_dropped_flows_total +%.0f" % kdrop)
        if udp_ratio is not None and udp_ratio > 0:
            why.append("kernel UDP RcvbufErrors +%.0f (%.2f%% of datagrams)" % (rcv, 100 * udp_ratio))
        if rx is not None and sent_pkts and rx < a.ratio * sent_pkts:
            why.append("datagrams received %.0f of %.0f sent" % (rx, sent_pkts))
        why.append("producer buffer peak %.0f flows (%.0f%% of capacity)" % (buf_max, 100 * buf_frac))
        if derr:
            why.append("decoder errors +%.0f" % derr)
        probs.append((stage, "; ".join(why)))
    elif udp_ratio is not None and udp_ratio > 0:
        notes.append("kernel UDP RcvbufErrors +%.0f (%.3f%% of datagrams, under the %.1f%% alert threshold)" % (rcv, 100 * udp_ratio, 100 * a.udp_loss))

    # ---- Kafka offsets, Connect, ClickHouse
    prod = rate(S, "produced")
    stored_tail = rate(tail_rows, "stored")
    consumed_tail = rate(tail_rows, "committed")
    lag_s = slope([r["t"] for r in tail_rows], [r["lag"] for r in tail_rows])
    lag_max = a.lag_slope_frac * a.target
    if prod is None or prod < need:
        probs.append(("goflow2 Kafka producer",
                      "flows-raw gained %.0f/s < %.0f/s (decoded %.0f/s: what goflow2 decoded did not all reach the topic, or the topic's offsets are not being read)"
                      % (prod or 0, need, dec / window if window else 0)))
    connect_short = (lag_s > lag_max) or consumed_tail is None or consumed_tail < need
    if lag_s > lag_max:
        probs.append(("Connect", "consumer lag grows %.0f rows/s over the last %.0fs (limit %.0f rows/s)" % (lag_s, a.tail, lag_max)))
    if consumed_tail is None or consumed_tail < need:
        probs.append(("Connect", "consumer group advanced %.0f/s over the last %.0fs < %.0f/s" % (consumed_tail or 0, a.tail, need)))
    if stored_tail is None or stored_tail < need:
        probs.append(("Connect" if connect_short else "ClickHouse",
                      "stored %.0f/s over the last %.0fs < %.0f/s%s" % (stored_tail or 0, a.tail, need,
                                                                       "" if not connect_short else " (consumption is short too)")))
    if S[-1].get("uncommitted"):
        notes.append("%d partition(s) of flows-raw had no committed offset at the end: their backlog is not in 'lag'" % S[-1]["uncommitted"])
    if S[-1].get("shard1") is None:
        notes.append("fewer than 2 ClickHouse shard columns in samples.tsv")
    if dec and prod is not None and prod * window > 1.01 * dec + 1000:
        notes.append("flows-raw gained %.0f offsets but goflow2 decoded %.0f flows: another producer writes to the topic, or flows were duplicated" % (prod * window, dec))
    lost = (S[-1]["produced"] - S[0]["produced"]) - (S[-1]["stored"] - S[0]["stored"]) - (S[-1]["lag"] - S[0]["lag"])

    # ---- per pod and CPU
    per_col = {}
    for r in col:
        per_col.setdefault(r["pod"], []).append(r)
    collectors = {}
    for p, rows in sorted(per_col.items()):
        d = pod_delta(rows, "decoded")
        collectors[p] = {"decoded_per_s": round((d or 0) / window) if window else 0,
                         "dropped_packets": pod_delta(rows, "dropped_pkts"), "kafka_dropped": pod_delta(rows, "kafka_dropped"),
                         "rcvbuf_errors": pod_delta(rows, "rcvbuf_errors"),
                         "buffered_max": max([x["buffered"] for x in rows if x.get("buffered") is not None] or [0])}
    per_snd = {}
    for r in snd:
        per_snd.setdefault(r["pod"], []).append(r)
    snd_rates = [pod_delta(rows, "flows") / window for rows in per_snd.values()] if window else []
    cpu = {}
    cpu_pods = {}
    for r in read(os.path.join(a.dir, "cpu.tsv")):
        cpu.setdefault(r["component"], {}).setdefault(r["t"], []).append((r["cpu_m"], r["mem_mi"]))
        if r["component"] == "goflow2":
            cpu_pods.setdefault(r["pod"], []).append(r["cpu_m"])
    cpu_sum = {}
    for comp, byt in sorted(cpu.items()):
        cs = [sum(c for c, _ in v) for v in byt.values()]
        ms = [sum(m for _, m in v) for v in byt.values()]
        cpu_sum[comp] = {"pods": max(len(v) for v in byt.values()), "cpu_cores_mean": round(statistics.mean(cs) / 1000, 2),
                         "cpu_cores_max": round(max(cs) / 1000, 2), "mem_mi_max": round(max(ms))}
    for p, v in cpu_pods.items():
        collectors.setdefault(p, {})["cpu_cores_mean"] = round(statistics.mean(v) / 1000, 2)
        collectors[p]["cpu_cores_max"] = round(max(v) / 1000, 2)

    first = min((ORDER.index(s) for s, _ in probs), default=None)
    res = {
        "verdict": "FAIL" if probs else "PASS", "first_short_stage": ORDER[first] if first is not None else None,
        "problems": ["%s: %s" % (s, t) for s, t in probs], "notes": notes,
        "target_per_s": a.target, "threshold_per_s": need, "window_s": round(window), "tail_s": round(a.tail), "samples": len(S),
        "sent_per_s": round(sent_rate), "sent_packets_per_s": round(sent_pkts / window) if window else 0,
        "sender_pods": sender_pods, "sender_per_pod_per_s_min_max": [round(min(snd_rates)), round(max(snd_rates))] if snd_rates else None,
        "decoded_per_s": round(dec / window) if window else 0, "decoded_over_sent": round(dec / sent, 4) if sent else None,
        "goflow2_dropped_packets": qdrop, "goflow2_kafka_dropped_flows": kdrop, "decoder_errors": derr,
        "kernel_udp_rcvbuf_errors": rcv, "kernel_udp_loss_ratio": udp_ratio, "producer_buffer_peak_flows": buf_max, "producer_buffer_peak_frac": round(buf_frac, 4),
        "produced_per_s": round(prod or 0), "consumed_per_s_tail": round(consumed_tail or 0),
        "stored_per_s_tail": round(stored_tail or 0), "stored_per_s_window": round(rate(S, "stored") or 0),
        "lag_slope_per_s_tail": round(lag_s, 1), "lag_slope_limit_per_s": lag_max, "lag_max": max(r["lag"] for r in S), "lag_end": S[-1]["lag"],
        "rows_unaccounted": round(lost), "collectors": collectors, "cpu": cpu_sum,
    }
    with open(os.path.join(a.dir, "summary.json"), "w") as f:
        json.dump(res, f, indent=2)
    out = ["%s  target %d flows/s, need >= %.0f/s%s" % (res["verdict"], a.target, need,
                                                       "" if not probs else "   FIRST STAGE SHORT: %s" % res["first_short_stage"]),
           "  senders sent                  %8.0f flows/s  %6.0f datagrams/s  (%d pods%s)" % (
               res["sent_per_s"], res["sent_packets_per_s"], sender_pods,
               ", per pod %d-%d" % tuple(res["sender_per_pod_per_s_min_max"]) if snd_rates else ""),
           "  goflow2 decoded (v9/IPFIX)    %8.0f flows/s  = %s of sent" % (res["decoded_per_s"], "%.2f%%" % (100 * dec / sent) if sent else "n/a"),
           "  goflow2 dropped packets       %8s    kafka dropped flows %s    decoder errors %s" % (
               "%.0f" % qdrop if qdrop is not None else "n/a", "%.0f" % kdrop if kdrop is not None else "n/a", "%.0f" % derr if derr is not None else "n/a"),
           "  kernel UDP RcvbufErrors       %8s    (%s of datagrams)" % (
               "%.0f" % rcv if rcv is not None else "n/a", "%.3f%%" % (100 * udp_ratio) if udp_ratio is not None else "n/a"),
           "  producer buffer peak          %8.0f flows (%.1f%% of capacity)" % (buf_max, 100 * buf_frac),
           "  produced (flows-raw offsets)  %8.0f /s over %ds" % (res["produced_per_s"], window),
           "  consumed (group, last %ds)    %8.0f /s" % (a.tail, res["consumed_per_s_tail"]),
           "  stored (ClickHouse, last %ds) %8.0f /s   (window %.0f /s)" % (a.tail, res["stored_per_s_tail"], res["stored_per_s_window"]),
           "  lag: end %d, max %d rows; slope %.0f rows/s over the tail (limit %.0f)" % (res["lag_end"], res["lag_max"], lag_s, lag_max),
           "  produced - stored - lag growth over the window: %d rows (about 0 once drained)" % res["rows_unaccounted"]]
    if collectors:
        out.append("  per collector pod (decoded/s, queue drops, kafka drops, RcvbufErrors, buffer peak, CPU mean/max cores):")
        for p, c in collectors.items():
            out.append("    %-34s %7s  %5s %5s %6s %7s  %s" % (
                p, c.get("decoded_per_s", "-"), "%.0f" % c["dropped_packets"] if c.get("dropped_packets") is not None else "-",
                "%.0f" % c["kafka_dropped"] if c.get("kafka_dropped") is not None else "-",
                "%.0f" % c["rcvbuf_errors"] if c.get("rcvbuf_errors") is not None else "-", "%.0f" % c.get("buffered_max", 0),
                "%s/%s" % (c.get("cpu_cores_mean", "-"), c.get("cpu_cores_max", "-"))))
    if cpu_sum:
        out.append("  CPU / memory per component (cores mean / max, MiB max, summed over its pods):")
        for comp, c in cpu_sum.items():
            out.append("    %-10s %2d pods  %6.2f / %6.2f cores  %7d MiB" % (comp, c["pods"], c["cpu_cores_mean"], c["cpu_cores_max"], c["mem_mi_max"]))
    out += ["  FAIL %s: %s" % (s_, t_) for s_, t_ in probs if ORDER.index(s_) == first]
    out += ["  also short (downstream of %s, so expected): %s: %s" % (ORDER[first], s_, t_) for s_, t_ in probs if ORDER.index(s_) != first]
    out += ["  note: " + n for n in notes]
    text = "\n".join(out) + "\n"
    with open(os.path.join(a.dir, "summary.txt"), "w") as f:
        f.write(text)
    sys.stdout.write(text)
    sys.exit(1 if probs else 0)


if __name__ == "__main__":
    main()
