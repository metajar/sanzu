#!/usr/bin/env python3
"""Summarise paired A/B runs saved by loadtest/ab.sh.
  loadtest/ab_summary.py <series> <tagA> <tagB> [<tagC>...] [results dir]
Prints per-run rows (with host load), per-arm median and range, the paired differences to the first arm rep by rep,
and the result table (one line per arm)."""
import glob
import json
import os
import re
import statistics
import sys

series, tags = sys.argv[1], sys.argv[2:]
d = tags.pop() if os.path.isdir(tags[-1]) else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "docs", "benchmarks", "results")


def g(r, path):
    for k in path.split("."):
        if r is None:
            return None
        r = r.get(k) if isinstance(r, dict) else None
    return r


def sink(r, key):
    return g(r, "exact.sink_per_s." + key)


def ql(r, kind_user):
    """ClickHouse CPU-s of (user, kind) summed over both replicas in the steady window."""
    tot = 0.0
    for x in (g(r, "exact.query_log") or {}).values():
        for u in x["by_user_kind"]:
            if (u["user"], u["query_kind"]) == kind_user:
                tot += u["cpu_s"]
    return tot


def sink_split(r):
    """sanzu_ingest CPU-s over both replicas (initial and secondary queries) by what the query is, from the query text:
    lookup = the bitmap lookup, detail = the hit confirmation (Detail, replicas, parts, zookeeper, replication queue),
    insert = INSERTs, other = the rest (start-up checks)."""
    out = {"lookup": 0.0, "detail": 0.0, "insert": 0.0, "other": 0.0}
    for x in (g(r, "exact.query_log") or {}).values():
        for q in x.get("sink_shapes") or []:
            t = q.get("sample", "")
            if q["query_kind"] == "Insert":
                k = "insert"
            elif "groupBitmap" in t or "bitmapBuild" in t:
                k = "lookup"
            elif "_part AS part" in t or "system.replicas" in t or "system.parts" in t or "system.zookeeper" in t \
                    or "replication_queue" in t:
                k = "detail"
            else:
                k = "other"
            out[k] += q["cpu_s"]
    return out


M = [
    ("connect CPU-s/1M rows", "exact.connect_cpu_s_per_1M_rows"),
    ("clickhouse CPU-s/1M rows", "exact.clickhouse_cpu_s_per_1M_rows"),
    ("keeper CPU-s/1M rows", "exact.keeper_cpu_s_per_1M_rows"),
    ("sustained rows/s", "sustained_rows_per_s"),
    ("lag avg", "lag_avg"),
    ("ttq p50 s", "time_to_queryable_s.p50"),
    ("ttq p99 s", "time_to_queryable_s.p99"),
    ("connect peak mem bytes", "connect_mem_peak_bytes_max"),
    ("connect alloc B/row", "exact.connect_alloc_bytes_per_row"),
    ("loss %", "loss_pct"),
    ("duplicates", "duplicates"),
    ("INSERT/s (sink metric)", "exact.sink_per_s.inserts"),
    ("rows already_stored/s", "exact.sink_per_s.rows_already_stored"),
    ("detail_lookups/s", "exact.sink_per_s.detail_lookups"),
    ("drain s", "drain_s"),
    ("rows per INSERT", "exact.inserts.rows_per_insert"),
    ("INSERT p50 ms", "exact.inserts.latency_ms.p50"),
    ("INSERT p95 ms", "exact.inserts.latency_ms.p95"),
    ("INSERT p99 ms", "exact.inserts.latency_ms.p99"),
    ("INSERT max ms", "exact.inserts.latency_ms.max"),
    ("failed INSERTs", "exact.inserts.failed"),
    ("INSERTs sent again", "exact.inserts.sent_again"),
    ("INSERTs at once avg", "exact.inserts.running.avg"),
    ("INSERTs at once max", "exact.inserts.running.max"),
    ("lag growth rows/s", "lag_growth_rows_per_s"),
    ("produced - stored growth/s", "window.backlog_growth_rows_per_s"),
    ("stored rows/s (window)", "window.stored_per_s"),
    ("clickhouse-01 % of CPU", "window.containers.clickhouse-01-1.of_limit_pct"),
    ("clickhouse-01 % throttled", "window.containers.clickhouse-01-1.throttled_pct"),
    ("clickhouse-01 % disk wait", "window.containers.clickhouse-01-1.io_some_pct"),
    ("clickhouse-02 % of CPU", "window.containers.clickhouse-02-1.of_limit_pct"),
    ("clickhouse-02 % throttled", "window.containers.clickhouse-02-1.throttled_pct"),
    ("clickhouse-02 % disk wait", "window.containers.clickhouse-02-1.io_some_pct"),
    ("connect % of CPU", "window.containers.connect-1.of_limit_pct"),
    ("connect % throttled", "window.containers.connect-1.throttled_pct"),
    ("connect % disk wait", "window.containers.connect-1.io_some_pct"),
    ("kafka % of CPU", "window.containers.kafka-1.of_limit_pct"),
    ("kafka % throttled", "window.containers.kafka-1.throttled_pct"),
    ("kafka % disk wait", "window.containers.kafka-1.io_some_pct"),
    ("disk busy %", "window.disk_busy_pct"),
    ("longest hold s", "sink_trouble.blocked_max_s"),
    ("file syncs per INSERT", "exact.inserts.per_insert.FileSync"),
    ("dir syncs per INSERT", "exact.inserts.per_insert.DirectorySync"),
    ("part_log syncs/new part", "exact.inserts.written_parts.FileSync_per_part"),
    ("part_log syncs/fetch", "exact.inserts.fetched_parts.FileSync_per_part"),
    ("Keeper reads/s", "keeper.per_s.reads"),
    ("Keeper writes/s", "keeper.per_s.writes"),
    ("Keeper reads/INSERT", "keeper.per_insert.reads"),
    ("Keeper writes/INSERT", "keeper.per_insert.writes"),
    ("part-list Gets/INSERT", "keeper.paths.part_list_gets_per_insert"),
    ("raw parts listed at end", "keeper.parts_end_max"),
    ("Keeper memory peak bytes", "keeper.mem.peak"),
    ("Keeper memory w/o cache", "keeper.mem.anon"),
    ("Keeper memory limit bytes", "keeper.mem.limit"),
    ("host load steady avg", "host_load_1m.steady_avg"),
]
ta = tags[0]
runs = {t: {} for t in tags}
for f in sorted(glob.glob(os.path.join(d, "*-%s-*-rep*.json" % series))):
    m = re.search(r"-%s-(.+)-rep(\d+)\.json$" % re.escape(series), f)
    if m and m.group(1) in runs:
        runs[m.group(1)][int(m.group(2))] = (os.path.basename(f), json.load(open(f)))
rejected = sorted(glob.glob(os.path.join(d, "*-%s-*-INVALID-*.json" % series)))
print("## per run")
for t in tags:
    for i, (fn, r) in sorted(runs[t].items()):
        hl = g(r, "host_load_1m") or {}
        print("%s rep%d %s load %s -> %s  %s" % (t, i, fn[:16], hl.get("start"), hl.get("end"),
              "  ".join("%s=%s" % (n, g(r, p)) for n, p in M[:7])))
if rejected:
    print("\n## rejected runs (not in the numbers below)")
for f in rejected:
    r = json.load(open(f))
    hl = g(r, "host_load_1m") or {}
    print("%s load %s -> %s  %s=%s  %s" % (os.path.basename(f), hl.get("start"), hl.get("end"), "sustained rows/s",
                                           r.get("sustained_rows_per_s"), "; ".join(r.get("failures") or []) or r.get("result")))
print("\n## errors by class, holds by reason, consumer lag over time (t s: lag), per run")
for t in tags:
    for i, (fn, r) in sorted(runs[t].items()):
        tr = r.get("sink_trouble") or {}
        print("%s rep%d errors %s holds %s lag %s" % (t, i, tr.get("errors_by_class"), tr.get("blocked_max_s_by_reason"), " ".join(
            "%d:%s" % (s["t"], "?" if s.get("lag") is None else int(s["lag"])) for s in r.get("samples") or [])))
extra = [("sanzu_ingest INSERT CPU-s (steady window)", lambda r: ql(r, ("sanzu_ingest", "Insert"))),
         ("sanzu_ingest SELECT CPU-s (steady window)", lambda r: ql(r, ("sanzu_ingest", "Select")))]
print("\n## per arm: median [min..max]; paired difference to %s, rep by rep" % ta)
for n, p in M:
    row = []
    for t in tags:
        v = [g(r, p) for _, r in runs[t].values() if g(r, p) is not None]
        row.append("%s: %-30s" % (t, "%s [%s..%s]" % (round(statistics.median(v), 2), round(min(v), 2), round(max(v), 2)) if v else "n/a"))
    for t in tags[1:]:
        ds = []
        for i in sorted(set(runs[ta]) & set(runs[t])):
            a, b = g(runs[ta][i][1], p), g(runs[t][i][1], p)
            if a is not None and b is not None:
                ds.append("%+.2f (%+.1f%%)" % (b - a, 100 * (b - a) / a if a else float("nan")))
        row.append("%s-%s: %s" % (t, ta, "  ".join(ds)))
    print("%-26s %s" % (n, " ".join(row)))
for n, fn in extra:
    print("%-26s %s" % (n, "   ".join("%s: %s" % (t, [round(fn(r), 2) for _, r in runs[t].values()]) for t in tags)))

print("\n## sanzu_ingest CPU-s in the steady window by kind (both replicas, initial and secondary queries), per run")
print("%-18s %8s %8s %8s %8s   %s" % ("run", "insert", "lookup", "detail", "other", "(lookup + detail) / insert"))
for t in tags:
    for i, (fn, r) in sorted(runs[t].items()):
        c = sink_split(r)
        ratio = 100 * (c["lookup"] + c["detail"]) / c["insert"] if c["insert"] else float("nan")
        print("%-18s %8.2f %8.2f %8.2f %8.2f   %.1f %%  (gate: <= 10 %%)" % ("%s rep%d" % (t, i), c["insert"], c["lookup"], c["detail"], c["other"], ratio))

print("\n## fixed cost of lookup + Detail (absolute), per run: CPU-ms per claim (= per sink INSERT) and CPU-ms per second")
for t in tags:
    for i, (fn, r) in sorted(runs[t].items()):
        c = sink_split(r)
        w = g(r, "exact.cpu_window.window_wall_s") or g(r, "exact.window_wall_s") or ((g(r, "steady_window_s") or [0, 0])[1] - (g(r, "steady_window_s") or [0, 0])[0])
        ins_s = g(r, "exact.sink_per_s.inserts")
        if not ins_s or not w:
            continue
        claims = ins_s * w
        lk = c["lookup"] + c["detail"]
        print("%-10s claims %7.0f (%.2f/s)  lookup %.1f + detail %.1f CPU-ms per claim = %.1f; %.1f CPU-ms per second over the window of %.1f s"
              % ("%s rep%d" % (t, i), claims, ins_s, 1000 * c["lookup"] / claims, 1000 * c["detail"] / claims,
                 1000 * lk / claims, 1000 * lk / w, w))


def med(t, path):
    v = [g(r, path) for _, r in runs[t].values() if g(r, path) is not None]
    return statistics.median(v) if v else None


print("\n## result: medians per arm (lag: at the second point of the window, from Kafka; older reports: Prometheus; CPU-s per 1M rows: ClickHouse + Connect + Keeper)")
COLS = (("rows/s", "sustained_rows_per_s", 0), ("rows/INSERT", "exact.inserts.rows_per_insert", 0),
        ("p50 ms", "exact.inserts.latency_ms.p50", 0), ("p99 ms", "exact.inserts.latency_ms.p99", 0),
        ("at once", "exact.inserts.running.avg", 1), ("lag at end", "lag_end", 0))
CPU = ["exact.%s_cpu_s_per_1M_rows" % x for x in ("clickhouse", "connect", "keeper")]
print("| arm | runs | " + " | ".join(c[0] for c in COLS) + " | CPU-s/1M rows |")
print("|---|---|" + "---|" * (len(COLS) + 1))
for t in tags:
    cpu = [med(t, p) for p in CPU]
    cells = ["n/a" if med(t, p) is None else "%.*f" % (dg, med(t, p)) for _, p, dg in COLS]
    print("| %s | %d | %s | %s |" % (t, len(runs[t]), " | ".join(cells),
                                     "n/a" if None in cpu else "%.0f (%s)" % (sum(cpu), " + ".join("%.0f" % c for c in cpu))))
