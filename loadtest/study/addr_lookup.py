#!/usr/bin/env python3
"""T11: raw address lookup, bloom_filter skip index vs address projection (docs/benchmarks/addr-lookup.md).

python3 stdlib + the ClickHouse HTTP interface (port from ./.env CLICKHOUSE_HTTP_PORT). Runs against a
scratch table (default sanzu_study.big: a copy of flows_local holding the shared zipf dataset scaled to
>= 100M rows, see "Dataset" in the doc), never against sanzu.flows_local.

Subcommands (each prints the table it reports; --help on each):
  scale     build the scaled table from a scratch copy of the shared dataset
  prep      add the candidate indexes / projections to the table, MATERIALIZE them, print duration + sizes
  sizes     bytes on disk per column / index / projection and as % of the table
  pick      choose the predicate set (rare / busy / CIDR /64 / rare+exporter+proto) and print it
  bench     paired alternating A/B per predicate class: CPU time, read_rows, read_bytes, marks (>= 3 reps)
  conc      p50/p95 wall-clock with N concurrent clients (quiet window only; ask the lead)
  insert    INSERT CPU time of 50,000 rows into empty tables with / without each candidate (paired)
  explain   EXPLAIN indexes=1, projections=1 of the sink's offset lookup (prov_bm check, exactly-once cond. 4)

Load average: bench / insert wait until `uptime` 1-min load < --max-load (default 32) before each rep and
print the load next to the numbers.
"""
import argparse
import json
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DB = "sanzu_study"

# The columns the raw-flows dashboard table selects (grafana/dashboards/raw-flows.json).
DASH_COLS = ("time_received, exporter_name, exporter_address, in_if_index, out_if_index, src_addr, src_port, "
             "dst_addr, dst_port, proto, bytes, packets, sampling_rate, src_as, dst_as, tcp_flags, flow_type")

# variant -> query settings that make the one scratch table behave as that variant
# use_query_condition_cache = 0: the cache remembers which granules matched a WHERE after the first run and would
# turn every repeat of a query into an index-like lookup for all variants alike, hiding what is measured.
_COLD = {"use_query_condition_cache": 0}
VARIANTS = {
    "none": dict(_COLD, use_skip_indexes=0, optimize_use_projections=0),
    "bf_g1": dict(_COLD, optimize_use_projections=0, ignore_data_skipping_indices="src_bf4,dst_bf4"),
    "bf_g4": dict(_COLD, optimize_use_projections=0, ignore_data_skipping_indices="src_bf1,dst_bf1"),
    "proj": dict(_COLD, use_skip_indexes=0, optimize_use_projections=1),
}


def port():
    p = os.environ.get("CLICKHOUSE_HTTP_PORT")
    if not p:
        with open(os.path.join(ROOT, ".env")) as f:
            m = re.search(r"^CLICKHOUSE_HTTP_PORT=(\d+)", f.read(), re.M)
            p = m.group(1) if m else "8123"
    return p


def ch(sql, settings=None, qid=None, fmt=None, timeout=3600):
    params = {"database": DB}
    if settings:
        params.update(settings)
    if qid:
        params["query_id"] = qid
    if fmt:
        sql = sql.rstrip().rstrip(";") + " FORMAT " + fmt
    url = "http://127.0.0.1:%s/?%s" % (port(), urllib.parse.urlencode(params))
    req = urllib.request.Request(url, data=sql.encode())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        raise SystemExit("ClickHouse error: %s\n%s" % (e.read().decode()[:800], sql[:400]))


def rows(sql, **kw):
    out = ch(sql, fmt="JSONCompact", **kw)
    return json.loads(out)["data"] if out.strip() else []


def load1():
    with open("/proc/loadavg") as f:
        return float(f.read().split()[0])


def wait_quiet(max_load):
    t0 = time.time()
    while load1() >= max_load:
        if time.time() - t0 > 1800:
            raise SystemExit("load average stayed >= %s for 30 min; not measuring" % max_load)
        time.sleep(10)
    return load1()


def flush_logs():
    ch("SYSTEM FLUSH LOGS")


def qstats(tag):
    """CPU µs, read rows/bytes, selected marks, duration of the query run with log_comment = tag."""
    r = []
    for _ in range(30):  # the log flush can lag the query by a moment
        r = rows("SELECT ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'], read_rows, "
                 "read_bytes, ProfileEvents['SelectedMarks'], query_duration_ms FROM system.query_log "
                 "WHERE type = 'QueryFinish' AND log_comment = '%s' ORDER BY event_time_microseconds DESC LIMIT 1" % tag)
        if r:
            break
        time.sleep(1)
        flush_logs()
    if not r:
        raise SystemExit("no query_log row for " + tag)
    return {"cpu_ms": float(r[0][0]) / 1000, "rows": int(r[0][1]), "bytes": int(r[0][2]),
            "marks": int(r[0][3]), "ms": int(r[0][4])}


# ---------------------------------------------------------------- scale / prep / sizes

def cmd_scale(a):
    """INSERT ... SELECT of 34 address-remapped copies of the source table into DB.<table>, in 500k-row blocks.

    clustered: copy k keeps its 7.7-minute shape and lands in day k%15 (every address then lives in a few
               short windows: flatters any index for busy addresses; kept as a sensitivity layout).
    spread:    every row gets a pseudo-random time_received over the 15 days (an address appears throughout
               the retention, like a real busy host); this is the layout the decision is made on.
    The address remap xors the low 32 bits with a per-copy-class salt (8 classes): families, /64 prefixes of IPv6
    and the zipf rank distribution are kept; the address pool grows from ~100k to ~790k.
    """
    ch("CREATE TABLE IF NOT EXISTS %s.%s AS sanzu.flows_local ENGINE = MergeTree "
       "PARTITION BY toYYYYMMDD(time_received) "
       "ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)" % (DB, a.table))
    t0 = rows("SELECT toUnixTimestamp(min(time_received)) FROM %s.%s" % (DB, a.source))[0][0]
    base = int(time.mktime(time.strptime("2026-11-24 06:00:00", "%Y-%m-%d %H:%M:%S"))) - time.timezone
    for k in range(a.copies):
        if a.layout == "clustered":
            shift = "(toDateTime(%d) + (%d %% 15) * 86400 + intDiv(%d, 15) * 4 * 3600 - toDateTime(%s))" % (base, k, k, t0)
        else:
            shift = ("(toDateTime(%d) + toUInt32(cityHash64(src_addr, dst_addr, src_port, dst_port, time_received, "
                     "kafka_offset, %d) %% (15 * 86400 - 1)) - time_received)" % (base - 6 * 3600, k))
        ch("INSERT INTO %s.%s SELECT * REPLACE (time_received + %s AS time_received, "
           "time_flow_start + %s AS time_flow_start, time_flow_end + %s AS time_flow_end, "
           "toIPv6(bitXor(toUInt128(src_addr), toUInt128(toUInt32(cityHash64(%d))))) AS src_addr, "
           "toIPv6(bitXor(toUInt128(dst_addr), toUInt128(toUInt32(cityHash64(%d))))) AS dst_addr, "
           "kafka_offset + %d AS kafka_offset) FROM %s.%s "
           "SETTINGS max_insert_block_size = 500000, min_insert_block_size_rows = 500000, max_threads = 4"
           % (DB, a.table, shift, shift, shift, k % 8 + 1, k % 8 + 101, k * 10000000, DB, a.source))
        print("copy %d/%d  load %.1f" % (k + 1, a.copies, load1()), flush=True)
    for p in rows("SELECT DISTINCT partition FROM system.parts WHERE database = '%s' AND table = '%s' AND active ORDER BY 1"
                  % (DB, a.table)):
        ch("OPTIMIZE TABLE %s.%s PARTITION %s FINAL" % (DB, a.table, p[0]), settings={"max_threads": 4})
    print(rows("SELECT count(), uniqExact(src_addr), min(time_received), max(time_received) FROM %s.%s" % (DB, a.table)))


def timed_mutation(sql, what):
    """Run an ALTER ... MATERIALIZE with mutations_sync=2; print seconds, parts mutated and the part sizes.

    A MATERIALIZE mutation hardlinks the unchanged column files of every part and writes only the new index /
    projection files, so the bytes it writes are the index / projection size (printed by `sizes`); the part
    sizes below are what the mutated parts weigh in total, not what was written.
    """
    t0 = rows("SELECT toString(now64(6))")[0][0]
    ch(sql, settings={"mutations_sync": 2, "alter_sync": 2})
    flush_logs()
    w = rows("SELECT count(), sum(size_in_bytes), min(event_time_microseconds), max(event_time_microseconds), "
             "round(dateDiff('millisecond', min(event_time_microseconds - toIntervalMicrosecond(duration_ms * 1000)), "
             "max(event_time_microseconds)) / 1000, 1) FROM system.part_log WHERE database = '%s' AND table = '%s' "
             "AND event_type = 'MutatePart' AND event_time_microseconds >= toDateTime64('%s', 6)" % (DB, a_table(), t0))[0]
    print("%-44s %7s s   %d parts mutated (%.2f GB of parts, data files hardlinked)" % (what, w[4], int(w[0]), int(w[1] or 0) / 1e9))
    return w[4]


_TABLE = ["big"]


def a_table():
    return _TABLE[0]


def cmd_prep(a):
    _TABLE[0] = a.table
    t = "%s.%s" % (DB, a.table)
    have = {r[0] for r in rows("SELECT name FROM system.data_skipping_indices WHERE database = '%s' AND table = '%s'"
                               % (DB, a.table))}
    have |= {r[0] for r in rows("SELECT name FROM system.projections WHERE database = '%s' AND table = '%s'"
                                % (DB, a.table))}
    if a.redo:  # drop the candidates (not prov_bm) and rebuild them: gives first-time MATERIALIZE durations
        for n in sorted(have):
            if n.endswith(("bf1", "bf4")):
                ch("ALTER TABLE %s DROP INDEX %s" % (t, n), settings={"alter_sync": 2, "mutations_sync": 2})
            elif n.endswith("_proj"):
                ch("ALTER TABLE %s DROP PROJECTION %s" % (t, n), settings={"alter_sync": 2, "mutations_sync": 2})
        have = {n for n in have if n == "prov_bm"}
    steps = []
    if "prov_bm" not in have and not a.no_prov:  # exactly-once 0203 projection, applied by hand on the scratch table (never committed)
        steps.append(("ALTER TABLE %s ADD %s" % (t, PROV_BM), "ALTER TABLE %s MATERIALIZE PROJECTION prov_bm" % t,
                      "projection prov_bm (exactly-once 0203)"))
    for g in (1, 4):
        for col, pre in (("src_addr", "src"), ("dst_addr", "dst")):
            name = "%s_bf%d" % (pre, g)
            if name not in have:
                steps.append(("ALTER TABLE %s ADD INDEX %s %s TYPE bloom_filter(0.01) GRANULARITY %d" % (t, name, col, g),
                              "ALTER TABLE %s MATERIALIZE INDEX %s" % (t, name), "index " + name))
    for col, pre in (("src_addr", "src"), ("dst_addr", "dst")):
        name = "%s_proj" % pre
        if name not in have:
            steps.append(("ALTER TABLE %s ADD PROJECTION %s (SELECT %s, _part_offset ORDER BY %s)" % (t, name, col, col),
                          "ALTER TABLE %s MATERIALIZE PROJECTION %s" % (t, name), "projection " + name))
    for add, mat, what in steps:
        if add:
            ch(add)
        timed_mutation(mat, "MATERIALIZE " + what)
    cmd_sizes(a)


def cmd_sizes(a):
    t = a.table
    r = rows("SELECT sum(rows), sum(data_compressed_bytes), sum(data_uncompressed_bytes) FROM system.parts "
             "WHERE database = '%s' AND table = '%s' AND active" % (DB, t))[0]
    n, tot = int(r[0]), int(r[1])
    print("table %s.%s: %d rows, %.2f GB compressed, %.2f B/row (uncompressed %.2f GB)" % (
        DB, t, n, tot / 1e9, tot / n, int(r[2]) / 1e9))
    print("%-14s %-12s %14s %10s %8s" % ("kind", "name", "bytes", "B/row", "% of table"))
    for name, b in rows("SELECT name, sum(data_compressed_bytes) FROM system.data_skipping_indices WHERE database = '%s' "
                        "AND table = '%s' GROUP BY name ORDER BY name" % (DB, t)):
        print("%-14s %-12s %14d %10.3f %7.2f %%" % ("skip index", name, int(b), int(b) / n, 100 * int(b) / tot))
    for name, b in rows("SELECT name, sum(data_compressed_bytes) FROM system.projection_parts WHERE database = '%s' "
                        "AND table = '%s' AND active GROUP BY name ORDER BY name" % (DB, t)):
        print("%-14s %-12s %14d %10.3f %7.2f %%" % ("projection", name, int(b), int(b) / n, 100 * int(b) / tot))


# ---------------------------------------------------------------- predicates

def pick(table, seed=7):
    t = "%s.%s" % (DB, table)
    rare = [r[0] for r in rows(
        "SELECT toString(src_addr) FROM (SELECT src_addr, count() c FROM %s GROUP BY src_addr HAVING c <= 12) "
        "ORDER BY cityHash64(src_addr, %d) LIMIT 3" % (t, seed))]
    busy = rows("SELECT toString(src_addr), count() c FROM %s GROUP BY src_addr ORDER BY c DESC LIMIT 1" % t)[0]
    cidr = rows(
        "SELECT toString(IPv6CIDRToRange(src_addr, 64).1) p, toString(IPv6CIDRToRange(src_addr, 64).2) hi, count() c "
        "FROM %s WHERE ip_version = 6 AND NOT startsWith(toString(src_addr), '::ffff:') GROUP BY p, hi "
        "HAVING c BETWEEN 2000 AND 30000 ORDER BY cityHash64(p, %d) LIMIT 1" % (t, seed))[0]
    combo = []
    for ip in rare[:3]:
        e, pr = rows("SELECT toString(exporter_address), proto FROM %s WHERE src_addr = toIPv6('%s') LIMIT 1" % (t, ip))[0]
        combo.append((ip, e, pr))
    return {"rare": rare, "busy": busy, "cidr64": cidr, "combo": combo}


def predicates(p):
    """class -> list of WHERE fragments (one query per fragment per rep)."""
    return {
        "rare IP": ["src_addr = toIPv6('%s')" % ip for ip in p["rare"]],
        "busy IP (top zipf rank)": ["src_addr = toIPv6('%s')" % p["busy"][0]],
        "IPv6 /64 CIDR": ["src_addr >= toIPv6('%s') AND src_addr <= toIPv6('%s')" % (p["cidr64"][0], p["cidr64"][1])],
        "rare IP + exporter + proto": ["src_addr = toIPv6('%s') AND exporter_address = toIPv6('%s') AND proto = %s"
                                       % c for c in p["combo"]],
    }


def cmd_pick(a):
    p = pick(a.table)
    print(json.dumps(p, indent=1))
    t = "%s.%s" % (DB, a.table)
    for cls, fr in predicates(p).items():
        for w in fr:
            n = rows("SELECT count() FROM %s WHERE %s SETTINGS use_skip_indexes=0, optimize_use_projections=0" % (t, w))[0][0]
            print("%-28s matches %8s rows   %s" % (cls, n, w))


# ---------------------------------------------------------------- bench

def cmd_bench(a):
    t = "%s.%s" % (DB, a.table)
    preds = predicates(pick(a.table))
    names = a.variants.split(",")
    results = {}  # (class, variant) -> list of per-rep sums
    log = []
    # warm-up pass (not recorded): the same queries, so marks / page cache are warm for every variant
    for rep in range(-1, a.reps):
        for cls, frags in preds.items():
            order = names if rep % 2 == 0 else list(reversed(names))  # alternate who goes first
            for v in order:
                load = wait_quiet(a.max_load) if rep >= 0 else load1()
                agg = {"cpu_ms": 0.0, "rows": 0, "bytes": 0, "marks": 0, "ms": 0}
                for i, w in enumerate(frags):
                    tag = "u4-T11:%s:%s:%d:%d:%d" % (v, cls, rep, i, int(time.time() * 1000))
                    ch("SELECT %s FROM %s WHERE %s ORDER BY time_received DESC LIMIT 1000" % (DASH_COLS, t, w),
                       settings=dict(VARIANTS[v], log_comment=tag, max_threads=a.threads), fmt="Null")
                    flush_logs()
                    s = qstats(tag)
                    for k in agg:
                        agg[k] += s[k]
                if rep >= 0:
                    results.setdefault((cls, v), []).append((agg, load))
                    log.append("%s\t%s\t%d\t%.1f\t%.1f\t%d\t%d\t%d\t%d" % (
                        cls, v, rep, load, agg["cpu_ms"], agg["rows"], agg["bytes"], agg["marks"], agg["ms"]))
    print("# per rep: class, variant, rep, load1, cpu_ms, read_rows, read_bytes, selected_marks, duration_ms (summed over the class's queries)")
    print("\n".join(log))
    print()
    print("%-28s %-7s %10s %10s %14s %14s %10s  %s" % ("class", "variant", "cpu ms", "(min-max)", "read_rows",
                                                       "read_bytes", "marks", "load per rep"))
    for (cls, v), reps in results.items():
        cpu = [r[0]["cpu_ms"] for r in reps]
        print("%-28s %-7s %10.1f %10s %14d %14d %10d  %s" % (
            cls, v, statistics.median(cpu), "%.0f-%.0f" % (min(cpu), max(cpu)), reps[0][0]["rows"], reps[0][0]["bytes"],
            reps[0][0]["marks"], ",".join("%.1f" % r[1] for r in reps)))
    print()
    print("CPU per lookup, median of %d paired reps, relative to variant none:" % a.reps)
    for cls in preds:
        base = statistics.median([r[0]["cpu_ms"] for r in results[(cls, "none")]]) if (cls, "none") in results else None
        row = []
        for v in names:
            m = statistics.median([r[0]["cpu_ms"] for r in results[(cls, v)]])
            row.append("%s %.1f ms%s" % (v, m, " (x%.3f)" % (m / base) if base else ""))
        print("  %-28s %s" % (cls, " | ".join(row)))


# ---------------------------------------------------------------- insert overhead

INS_VARIANTS = {
    "base": [],
    "bf_g1": ["INDEX src_bf1 src_addr TYPE bloom_filter(0.01) GRANULARITY 1", "INDEX dst_bf1 dst_addr TYPE bloom_filter(0.01) GRANULARITY 1"],
    "bf_g4": ["INDEX src_bf4 src_addr TYPE bloom_filter(0.01) GRANULARITY 4", "INDEX dst_bf4 dst_addr TYPE bloom_filter(0.01) GRANULARITY 4"],
    "proj": ["PROJECTION src_proj (SELECT src_addr, _part_offset ORDER BY src_addr)",
             "PROJECTION dst_proj (SELECT dst_addr, _part_offset ORDER BY dst_addr)"],
}
# every variant also carries prov_bm (exactly-once, am/lead-exactly-once 0203) so the delta is the candidate alone
PROV_BM = ("PROJECTION prov_bm (SELECT toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024), "
           "groupBitmapState(kafka_offset) GROUP BY toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024)) "
           "WITH SETTINGS (index_granularity = 64)")


def cmd_insert(a):
    src = "%s.%s" % (DB, a.table)
    ch("DROP TABLE IF EXISTS %s.ins_stage" % DB)
    ch("CREATE TABLE %s.ins_stage ENGINE = Memory AS SELECT * FROM %s WHERE time_received >= toDateTime('2026-11-30 00:00:00') "
       "LIMIT %d" % (DB, src, a.rows))
    cols = rows("SELECT count() FROM %s.ins_stage" % DB)[0][0]
    print("staged %s rows" % cols)
    for v, defs in INS_VARIANTS.items():
        ch("DROP TABLE IF EXISTS %s.ins_%s" % (DB, v))
        extra = "".join(", " + d for d in defs + [PROV_BM])
        ch("CREATE TABLE %s.ins_%s AS %s.src ENGINE = MergeTree PARTITION BY toYYYYMMDD(time_received) "
           "ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)" % (DB, v, DB))
        for d in defs + [PROV_BM]:
            ch("ALTER TABLE %s.ins_%s ADD %s" % (DB, v, d.replace("PROJECTION ", "PROJECTION IF NOT EXISTS ", 1)))
    res = {v: [] for v in INS_VARIANTS}
    names = list(INS_VARIANTS)
    for rep in range(-1, a.reps):
        order = names if rep % 2 == 0 else list(reversed(names))
        for v in order:
            load = wait_quiet(a.max_load) if rep >= 0 else load1()
            tags = []
            for i in range(a.per_rep):  # several INSERTs per rep: one is ~100 ms, near the noise floor
                tag = "u4-T11-ins:%s:%d:%d:%d" % (v, rep, i, int(time.time() * 1000))
                ch("INSERT INTO %s.ins_%s SELECT * FROM %s.ins_stage" % (DB, v, DB),
                   settings={"log_comment": tag, "max_insert_threads": 1, "max_threads": 1})
                tags.append(tag)
            flush_logs()
            sts = [qstats(t) for t in tags]
            cpu = sum(x["cpu_ms"] for x in sts) / len(sts)
            dur = sum(x["ms"] for x in sts) / len(sts)
            if rep >= 0:
                res[v].append((cpu, dur, load))
    print("%-8s %12s %12s %12s  %s" % ("variant", "cpu ms", "duration ms", "vs base CPU", "(mean CPU ms per 50k INSERT, per rep; load per rep)"))
    base = statistics.median(r[0] for r in res["base"])
    for v in names:
        cpu = statistics.median(r[0] for r in res[v])
        dur = statistics.median(r[1] for r in res[v])
        print("%-8s %12.1f %12.0f %11.1f%%  min-of-reps %.1f (%+.1f %%)  %s; %s" % (v, cpu, dur, 100 * (cpu / base - 1),
              min(r[0] for r in res[v]), 100 * (min(r[0] for r in res[v]) / min(r[0] for r in res["base"]) - 1),
              ",".join("%.0f" % r[0] for r in res[v]), ",".join("%.1f" % r[2] for r in res[v])))
    print("(each rep = mean of %d INSERTs; each INSERT is %s rows from a Memory table into an empty MergeTree with prov_bm + the candidate; "
          "CPU = User+System time of the INSERT query; background merges are not included)" % (a.per_rep, cols))


# ---------------------------------------------------------------- wall clock under concurrency (quiet window only)

def cmd_conc(a):
    """p50 / p95 wall-clock of the lookup mix with --clients concurrent clients per variant (QUIET WINDOW ONLY)."""
    import concurrent.futures
    import random
    t = "%s.%s" % (DB, a.table)
    preds = predicates(pick(a.table))
    pool = [w for frags in preds.values() for w in frags]
    print("load average at start: %.1f" % load1())
    print("%-8s %8s %8s %8s %8s  %s" % ("variant", "queries", "p50 ms", "p95 ms", "max ms", "load at end"))
    for v in a.variants.split(","):
        rnd = random.Random(1)
        work = [rnd.choice(pool) for _ in range(a.queries)]

        def run(w):
            t0 = time.time()
            ch("SELECT %s FROM %s WHERE %s ORDER BY time_received DESC LIMIT 1000" % (DASH_COLS, t, w),
               settings=dict(VARIANTS[v], max_threads=a.threads), fmt="Null")
            return (time.time() - t0) * 1000
        with concurrent.futures.ThreadPoolExecutor(a.clients) as ex:
            lat = sorted(ex.map(run, work))
        print("%-8s %8d %8.0f %8.0f %8.0f  %.1f" % (v, len(lat), lat[len(lat) // 2], lat[int(len(lat) * 0.95) - 1], lat[-1], load1()))


# ---------------------------------------------------------------- prov_bm check

def cmd_explain(a):
    """EXPLAIN of the sink's offset lookup (enrichers/sink/ch_http.go Lookup on am/lead-exactly-once)."""
    t = a.table if "." in a.table else "%s.%s" % (DB, a.table)
    q = ("SELECT hostName() AS h, groupBitmapState(kafka_offset) AS s FROM %s "
         "WHERE toYYYYMMDD(time_received) = %d AND kafka_partition = %d AND intDiv(kafka_offset, 1024) BETWEEN %d AND %d "
         "GROUP BY toYYYYMMDD(time_received), kafka_partition, intDiv(kafka_offset, 1024)"
         % (t, a.day, a.partition, a.lo // 1024, a.hi // 1024))
    print(ch("EXPLAIN indexes = 1, projections = 1 " + q))
    print("--- same query, run: read_rows / CPU")
    tag = "u4-T11-explain:%d" % int(time.time() * 1000)
    ch(q, settings={"log_comment": tag}, fmt="Null")
    flush_logs()
    print(qstats(tag))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def add(name, fn, **kw):
        p = sub.add_parser(name, help=(fn.__doc__ or "").split("\n")[0].replace("%", "%%"))
        p.add_argument("--table", default="big")
        p.set_defaults(fn=fn)
        return p

    p = add("scale", cmd_scale)
    p.add_argument("--source", default="src", help="scratch table holding the shared dataset (default src)")
    p.add_argument("--copies", type=int, default=34)
    p.add_argument("--layout", choices=("spread", "clustered"), default="spread")
    p = add("prep", cmd_prep)
    p.add_argument("--no-prov", action="store_true", help="skip prov_bm (layouts where offsets do not follow time)")
    p.add_argument("--redo", action="store_true", help="drop the candidates and rebuild them (first-time MATERIALIZE durations)")
    add("sizes", cmd_sizes)
    add("pick", cmd_pick)
    p = add("bench", cmd_bench)
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--variants", default="none,bf_g1,bf_g4,proj")
    p.add_argument("--max-load", type=float, default=32.0)
    p.add_argument("--threads", type=int, default=4)
    p = add("insert", cmd_insert)
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--rows", type=int, default=50000)
    p.add_argument("--per-rep", type=int, default=10, help="INSERTs averaged per rep")
    p.add_argument("--max-load", type=float, default=32.0)
    p = add("conc", cmd_conc)
    p.add_argument("--clients", type=int, default=8)
    p.add_argument("--queries", type=int, default=200)
    p.add_argument("--variants", default="none,bf_g1,bf_g4,proj")
    p.add_argument("--threads", type=int, default=4)
    p = add("explain", cmd_explain)
    p.add_argument("--day", type=int, default=20261130)
    p.add_argument("--partition", type=int, default=3)
    p.add_argument("--lo", type=int, default=1000)
    p.add_argument("--hi", type=int, default=1100)
    a = ap.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
