#!/usr/bin/env python3
"""Verdict for one measure.sh run: PASS/FAIL against the target. Reads <dir>/samples.tsv (and
cpu.tsv when present), writes <dir>/summary.json and <dir>/summary.txt, exits 0 PASS / 1 FAIL.

  summarize.py DIR --target 50000 [--ratio 0.98] [--tail 600] [--lag-slope-frac 0.005]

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


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dir")
    ap.add_argument("--target", type=float, required=True)
    ap.add_argument("--ratio", type=float, default=0.98)
    ap.add_argument("--tail", type=float, default=600)
    ap.add_argument("--lag-slope-frac", type=float, default=0.005)
    a = ap.parse_args()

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

    cpu = {}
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

    res = {
        "verdict": "FAIL" if problems else "PASS",
        "problems": problems, "notes": notes,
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
    out += ["  FAIL: " + p for p in problems] + ["  note: " + n for n in notes]
    text = "\n".join(out) + "\n"
    with open(os.path.join(a.dir, "summary.txt"), "w") as f:
        f.write(text)
    sys.stdout.write(text)
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
