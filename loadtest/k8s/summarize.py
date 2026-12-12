#!/usr/bin/env python3
"""Verdict for one measure.sh run: PASS/FAIL against the target. Reads <dir>/samples.tsv (and
cpu.tsv when present, and the node CPU steal samples), writes <dir>/summary.json, <dir>/summary.txt and
<dir>/steal.tsv, exits 0 PASS / 1 FAIL / 3 INVALID.

  summarize.py DIR --target 50000 [--ratio 0.98] [--tail 600] [--lag-slope-frac 0.005] [--steal-max 5|off]
  summarize.py DIR --steal-only [--steal-max 5|off]     per-node steal of DIR/steal-raw.tsv (steal.sh)

INVALID (beats PASS and FAIL; the run says nothing about Sanzu and is to be repeated) when, on any node, the
steal of more than one sample interval or the window mean is above --steal-max, or steal data is missing (no
node list, a node with a release pod and no readings, readings not covering the window). --steal-max off
records steal without judging it. Nodes without a release pod are listed as "not measured".

CPU per stored row: a component's mean cores over the window (samples in which all its pods reported) divided
by the stored rows/s of the window; "missing" when fewer than 80 % of the samples are complete.

samples.tsv (tab separated, one row per sample, header first):
  t           unix seconds of the sample
  produced    sum over partitions of the flows-raw log-end offset (all flows ever produced there)
  committed   sum of group sanzu-connect's committed offsets (partitions that have one)
  lag         sum of LAG over those partitions
  uncommitted partitions of flows-raw without a committed offset (their backlog is not in lag)
  shard0 shard1 ...   count() of sanzu.flows_local on replica 0 of each shard

PASS needs ALL of
  produced rate   >= ratio x target   over the window (else the generators were the limit)
  stored rate     >= ratio x target   over the last --tail seconds (Delta of the summed shard counts)
  lag not growing over the last --tail seconds: least-squares slope <= lag-slope-frac x target rows/s
"""
import argparse
import csv
import json
import os
import statistics
import sys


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


def load(path):
    rows = []
    with open(path) as f:
        for r in csv.DictReader(f, delimiter="\t"):
            d = {k: float(v) for k, v in r.items() if v not in ("", None)}
            shards = [k for k in r if k.startswith("shard")]
            d["stored"] = sum(d.get(k, 0) for k in shards)
            d["nshards"] = len(shards)
            rows.append(d)
    return rows


STEAL_FIELDS = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")   # guest is inside user


def steal_eval(d, start, end, max_pct, interval):
    """-> (per-node dict, reasons the run is invalid, notes). Writes d/steal.tsv."""
    npath, rpath = os.path.join(d, "steal-nodes.tsv"), os.path.join(d, "steal-raw.tsv")
    if not (os.path.exists(npath) and os.path.exists(rpath)):
        msg = ["no steal data (steal-nodes.tsv / steal-raw.tsv missing)"]
        return ({}, [], msg) if max_pct is None else ({}, msg, [])
    with open(npath) as f:
        pods = dict(line.rstrip("\n").split("\t", 1) for line in f if line.strip())
    raw = {}
    with open(rpath) as f:
        for r in csv.DictReader(f, delimiter="\t"):
            try:
                v = [int(r[k]) for k in STEAL_FIELDS]
                raw.setdefault(r["node"], []).append((float(r["t"]), sum(v), v[3] + v[4], v[7]))
            except (TypeError, ValueError):
                continue
    times = sorted({s[0] for samples in raw.values() for s in samples})
    if len(times) > 1:   # a slow probe stretches the loop: judge gaps against the spacing really achieved
        interval = max(interval or 0, statistics.median(b - a for a, b in zip(times, times[1:])))
    if start is None and times:
        start, end = times[0], times[-1]
    nodes, invalid, notes, lines = {}, [], [], []
    for node, cand in sorted(pods.items()):
        if cand == "-":
            nodes[node] = {"status": "not measured"}
            notes.append("steal on node %s not measured: no Running release pod there" % node)
            continue
        s = sorted(raw.get(node, []))
        over, pcts, sum_total, sum_steal, broken = [], [], 0, 0, None
        for (t0, total0, idle0, st0), (t1, total1, idle1, st1) in zip(s, s[1:]):
            total = total1 - total0
            if total <= 0 or st1 < st0:
                broken = "counters went backwards at t=%d" % t1
                continue
            pct = 100.0 * (st1 - st0) / total
            lines.append((t1, node, pct, 100.0 * (total - (idle1 - idle0)) / total))
            pcts.append(pct)
            sum_total += total
            sum_steal += st1 - st0
            if max_pct is not None and pct > max_pct:   # an interval spanning a failed read counts for two
                over.append((t1, pct, max(1, round((t1 - t0) / interval)) if interval else 1))
        if not pcts:
            broken = broken or "no readings (kubectl exec failed on %s, see steal.err)" % cand
        elif interval and (s[0][0] - start > 1.05 * interval or end - s[-1][0] > 1.05 * interval):
            broken = broken or "readings cover t=%d..%d only, window t=%d..%d" % (s[0][0], s[-1][0], start, end)
        elif interval and max(b[0] - a[0] for a, b in zip(s, s[1:])) > 2.5 * interval:
            broken = broken or "a gap of more than two intervals between readings"
        mean = 100.0 * sum_steal / sum_total if sum_total else None
        nodes[node] = {"status": "missing" if broken else "measured", "intervals": len(pcts),
                       "mean_pct": None if mean is None else round(mean, 2),
                       "max_pct": round(max(pcts), 2) if pcts else None}
        if max_pct is None:
            if broken:
                notes.append("steal on node %s: %s" % (node, broken))
            continue
        if broken:
            invalid.append("steal data missing on node %s: %s" % (node, broken))
        if sum(n for _, _, n in over) > 1:
            invalid.append("steal above %g%% on node %s in %d intervals: %s" % (
                max_pct, node, sum(n for _, _, n in over), ", ".join("t=%d %.1f%%" % (t, p) for t, p, _ in over[:5])))
        if mean is not None and mean > max_pct:
            invalid.append("steal mean %.1f%% over the window on node %s is above %g%%" % (mean, node, max_pct))
    if not any(n["status"] != "not measured" for n in nodes.values()):
        (invalid if max_pct is not None else notes).append("steal data missing: no node with a release pod")
    with open(os.path.join(d, "steal.tsv"), "w") as f:
        f.write("t\tnode\tsteal_pct\ttotal_cpu_busy_pct\n")
        for t, node, pct, busy in sorted(lines):
            f.write("%d\t%s\t%.2f\t%.2f\n" % (t, node, pct, busy))
    return nodes, invalid, notes


def steal_lines(nodes):
    out = ["  CPU steal per node (%, mean / max interval):"]
    for name, n in nodes.items():
        if n.get("mean_pct") is None:
            out.append("    %-20s %s" % (name, "not measured" if n["status"] == "not measured" else "missing"))
        else:
            out.append("    %-20s %6.2f / %6.2f%s" % (name, n["mean_pct"], n["max_pct"],
                                                      "  (data incomplete)" if n["status"] == "missing" else ""))
    return out


def steal_max(v):
    return None if v == "off" else float(v)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dir")
    ap.add_argument("--target", type=float)
    ap.add_argument("--ratio", type=float, default=0.98)
    ap.add_argument("--tail", type=float, default=600)
    ap.add_argument("--lag-slope-frac", type=float, default=0.005)
    ap.add_argument("--steal-max", type=steal_max, default=os.environ.get("STEAL_MAX_PCT") or "5")
    ap.add_argument("--interval", type=float, default=30, help="SAMPLE_INTERVAL of the run")
    ap.add_argument("--steal-only", action="store_true")
    a = ap.parse_args()

    if a.steal_only:
        nodes, invalid, notes = steal_eval(a.dir, None, None, a.steal_max, None)
        print("\n".join(steal_lines(nodes) + ["  INVALID: " + p for p in invalid] + ["  note: " + n for n in notes]))
        sys.exit(3 if invalid else 0)
    if a.target is None:
        ap.error("--target is required")

    rows = load(os.path.join(a.dir, "samples.tsv"))
    problems, notes = [], []
    if len(rows) < 3:
        sys.exit("summarize: fewer than 3 samples in %s" % a.dir)
    window = rows[-1]["t"] - rows[0]["t"]
    tail_rows = [r for r in rows if r["t"] >= rows[-1]["t"] - a.tail]
    if window < a.tail:
        notes.append("window %.0fs is shorter than the %.0fs tail: whole window used for the tail checks" % (window, a.tail))
        tail_rows = rows
    need = a.ratio * a.target

    prod = rate(rows, "produced")
    stored_all = rate(rows, "stored")
    stored_tail = rate(tail_rows, "stored")
    consumed_tail = rate(tail_rows, "committed")
    lag_s = slope([r["t"] for r in tail_rows], [r["lag"] for r in tail_rows])
    lag_max = a.lag_slope_frac * a.target
    lag_start, lag_end = tail_rows[0]["lag"], tail_rows[-1]["lag"]

    if prod is None or prod < need:
        problems.append("produced %.0f/s < %.0f/s: the generators did not deliver the target (Kafka or the loader pods are the limit)" % (prod or 0, need))
    if stored_tail is None or stored_tail < need:
        problems.append("stored %.0f/s over the last %.0fs < %.0f/s" % (stored_tail or 0, a.tail, need))
    if lag_s > lag_max:
        problems.append("consumer lag grows %.0f rows/s over the last %.0fs (limit %.0f rows/s)" % (lag_s, a.tail, lag_max))
    if rows[-1].get("uncommitted", 0) > 0:
        notes.append("%d partition(s) of flows-raw had no committed offset at the end: their backlog is not in 'lag'" % rows[-1]["uncommitted"])
    if rows[-1]["nshards"] < 2:
        notes.append("only %d ClickHouse shard column(s) in samples.tsv" % rows[-1]["nshards"])
    # lost rows: produced during the window vs stored during the window, once the backlog is accounted for
    backlog_delta = rows[-1]["lag"] - rows[0]["lag"]
    unaccounted = (rows[-1]["produced"] - rows[0]["produced"]) - (rows[-1]["stored"] - rows[0]["stored"]) - backlog_delta

    cpu, per_row = {}, {}
    cpath = os.path.join(a.dir, "cpu.tsv")
    if os.path.exists(cpath):
        per = {}   # component -> {t -> [cpu_m summed over its pods]}
        with open(cpath) as f:
            for r in csv.DictReader(f, delimiter="\t"):
                per.setdefault(r["component"], {}).setdefault(r["t"], []).append((float(r["cpu_m"]), float(r["mem_mi"])))
        for comp, byt in sorted(per.items()):
            cpus = [sum(c for c, _ in v) for v in byt.values()]
            mems = [sum(m for _, m in v) for v in byt.values()]
            cpu[comp] = {"pods": max(len(v) for v in byt.values()), "cpu_cores_mean": round(statistics.mean(cpus) / 1000, 2),
                         "cpu_cores_max": round(max(cpus) / 1000, 2), "mem_mi_max": round(max(mems))}
    for comp in ("connect", "clickhouse", "keeper", "kafka"):
        cores = us = None
        if os.path.exists(cpath) and comp in per:
            npods = max(len(v) for v in per[comp].values())
            sampled = {int(r["t"]) for r in rows}
            full = [sum(c for c, _ in v) / 1000 for t, v in per[comp].items() if int(t) in sampled and len(v) == npods]
            if len(full) >= 0.8 * len(rows):
                cores = statistics.mean(full)
                if stored_all and stored_all > 0:
                    us = cores * 1e6 / stored_all
        per_row[comp] = {"cpu_cores_mean": None if cores is None else round(cores, 3),
                         "cpu_us_per_row": None if us is None else round(us, 2)}

    nodes, invalid, steal_notes = steal_eval(a.dir, rows[0]["t"], rows[-1]["t"], a.steal_max, a.interval)
    notes += steal_notes
    peaks = [n["max_pct"] for n in nodes.values() if n.get("max_pct") is not None]
    verdict = "INVALID" if invalid else "FAIL" if problems else "PASS"

    res = {
        "verdict": verdict,
        "invalid": invalid, "problems": problems, "notes": notes,
        "steal_max_pct_limit": a.steal_max, "steal": nodes, "steal_max_node_pct": max(peaks) if peaks else None,
        "cpu_per_row": per_row,
        "target_per_s": a.target, "threshold_per_s": need, "window_s": round(window), "tail_s": round(a.tail), "samples": len(rows),
        "produced_per_s": round(prod or 0), "stored_per_s_window": round(stored_all or 0), "stored_per_s_tail": round(stored_tail or 0),
        "consumed_per_s_tail": round(consumed_tail or 0),
        "lag_start_tail": lag_start, "lag_end_tail": lag_end, "lag_slope_per_s_tail": round(lag_s, 1), "lag_slope_limit_per_s": lag_max,
        "lag_max": max(r["lag"] for r in rows), "lag_end": rows[-1]["lag"],
        "rows_unaccounted": round(unaccounted), "cpu": cpu,
    }
    with open(os.path.join(a.dir, "summary.json"), "w") as f:
        json.dump(res, f, indent=2)
    out = ["%s  target %d flows/s, need >= %.0f/s" % (res["verdict"], a.target, need),
           "  produced (kafka offsets)      %8.0f /s over %ds" % (res["produced_per_s"], window),
           "  stored   (ClickHouse, window) %8.0f /s" % res["stored_per_s_window"],
           "  stored   (last %ds)          %8.0f /s" % (a.tail, res["stored_per_s_tail"]),
           "  consumed (group, last %ds)   %8.0f /s" % (a.tail, res["consumed_per_s_tail"]),
           "  lag: start-of-tail %d, end %d, max %d rows; slope %.0f rows/s (limit %.0f)" % (lag_start, lag_end, res["lag_max"], lag_s, lag_max),
           "  produced - stored - lag growth over the window: %d rows (about 0 once drained; rows still in flight or lost show here)" % res["rows_unaccounted"]]
    if cpu:
        out.append("  CPU / memory per component (cores mean / max, MiB max, summed over its pods):")
        for comp, c in cpu.items():
            out.append("    %-10s %2d pods  %6.2f / %6.2f cores  %7d MiB" % (comp, c["pods"], c["cpu_cores_mean"], c["cpu_cores_max"], c["mem_mi_max"]))
    out.append("  CPU per stored row over the window (mean cores, CPU-us per row):")
    for comp, c in per_row.items():
        out.append("    %-10s %s cores  %s us/row" % (comp, *("missing" if v is None else "%8.2f" % v
                                                          for v in (c["cpu_cores_mean"], c["cpu_us_per_row"]))))
    out += steal_lines(nodes) if nodes else ["  CPU steal per node: missing"]
    out += ["  INVALID: " + p for p in invalid]
    out += ["  FAIL: " + p for p in problems] + ["  note: " + n for n in notes]
    text = "\n".join(out) + "\n"
    with open(os.path.join(a.dir, "summary.txt"), "w") as f:
        f.write(text)
    sys.stdout.write(text)
    sys.exit(3 if invalid else 1 if problems else 0)


if __name__ == "__main__":
    main()
