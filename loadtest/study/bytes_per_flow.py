#!/usr/bin/env python3
"""T9: bytes per flow on disk and codec candidates (docs/benchmarks/storage.md).

  bytes_per_flow.py [--url URL] [steps]
steps (default: --sizes):
  --sizes     bytes per row of active parts (sum(data_compressed_bytes)/rows) for sanzu.flows_local and
              the three rollups, per column (system.parts_columns), with compression ratio, and the
              rollup bytes per raw row covered. Run after OPTIMIZE ... FINAL (done here with --optimize).
  --codecs    build copies sanzu_study.flows_codec_<variant> of flows_local (same ORDER BY, same
              rows) with codec variants per column class, OPTIMIZE FINAL, report total and per-column
              bytes for each variant against the baseline copy.
  --cpu       paired alternating A/B (--reps, default 3) of the dashboard query set (Raw flows + Top
              talkers panels on raw) and of INSERT ... SELECT into an empty copy, baseline vs the
              chosen variant (--variant, default: the best of --codecs). Reports CPU time
              (UserTimeMicroseconds + SystemTimeMicroseconds from system.query_log), read_rows,
              read_bytes and the load average per rep. Never reports wall-clock.
  --optimize  OPTIMIZE TABLE ... FINAL on the four tables before --sizes.
Counts and CPU time only; run alternation makes CPU claims robust to a busy host.
"""
import argparse
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

# Codec variants: column class -> CODEC(...) text. Baseline "base" = the table as migrated
# (default LZ4 except the kafka_* provenance columns, which already have ZSTD(1)/Delta).
TIMES = ["time_received", "time_flow_start", "time_flow_end"]
COUNTERS = ["bytes", "packets"]
IPV6 = ["exporter_address", "src_addr", "dst_addr"]
PORTS_AS = ["src_port", "dst_port", "src_as", "dst_as", "in_if_index", "out_if_index",
            "in_if_speed", "out_if_speed", "tcp_flags"]
SMALL = ["ip_version", "proto", "ip_tos", "forwarding_status", "sampling_rate"]
LC_COLS = ["flow_type", "exporter_name", "exporter_site", "exporter_role", "in_if_name",
           "in_if_description", "in_if_boundary", "out_if_name", "out_if_description",
           "out_if_boundary", "src_country", "dst_country", "src_net_name", "src_net_site",
           "src_net_role", "src_net_tenant", "dst_net_name", "dst_net_site", "dst_net_role",
           "dst_net_tenant"]
VARIANTS = {
    "times_delta_zstd": {c: "Delta, ZSTD(1)" for c in TIMES},
    "times_dd_zstd": {c: "DoubleDelta, ZSTD(1)" for c in TIMES},
    "counters_t64_zstd1": {c: "T64, ZSTD(1)" for c in COUNTERS},
    "counters_t64_zstd3": {c: "T64, ZSTD(3)" for c in COUNTERS},
    "counters_zstd3": {c: "ZSTD(3)" for c in COUNTERS},
    "ipv6_zstd3": {c: "ZSTD(3)" for c in IPV6},
    "ipv6_zstd1": {c: "ZSTD(1)" for c in IPV6},
    "ports_as_t64_zstd1": {c: "T64, ZSTD(1)" for c in PORTS_AS},
    "ports_as_zstd1": {c: "ZSTD(1)" for c in PORTS_AS},
    "small_zstd1": {c: "ZSTD(1)" for c in SMALL},
    "lc_zstd1": {c: "ZSTD(1)" for c in LC_COLS},
}
# all-in: the best of each class is chosen after the per-class results (see --combo)
ROLLUPS = ["flows_1m_local", "flows_5m_local", "flows_1h_local"]


def envfile():
    out = {}
    root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
    try:
        for line in open(os.path.join(root, ".env")):
            if "=" in line and not line.startswith("#"):
                k, v = line.strip().split("=", 1)
                out[k] = v
    except OSError:
        pass
    return out


class CH:
    def __init__(self, url):
        self.url = url

    def q(self, sql, settings=None):
        params = {"max_execution_time": "3600", "log_queries": "1"}
        params.update(settings or {})
        req = urllib.request.Request(self.url + "?" + urllib.parse.urlencode(params),
                                     data=sql.encode(), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=3700) as r:
                return r.read().decode().rstrip("\n")
        except urllib.error.HTTPError as e:
            sys.exit("ClickHouse error: %s\n--- query:\n%s" % (e.read().decode()[:600], sql[:600]))

    def rows(self, sql, **kw):
        t = self.q(sql, **kw)
        return [l.split("\t") for l in t.splitlines()] if t else []


def md(rows, head):
    out = ["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out)


def optimize(ch, tables):
    for t in tables:
        ch.q("OPTIMIZE TABLE %s FINAL" % t, settings={"alter_sync": "2"})


def table_sizes(ch, db, table):
    r = ch.rows("SELECT sum(rows), sum(data_compressed_bytes), sum(data_uncompressed_bytes) "
                "FROM system.parts WHERE database='%s' AND table='%s' AND active" % (db, table))[0]
    return int(r[0]), int(r[1]), int(r[2])


def column_sizes(ch, db, table):
    return ch.rows("SELECT column, any(type), sum(column_data_compressed_bytes), "
                   "sum(column_data_uncompressed_bytes), sum(rows) FROM system.parts_columns "
                   "WHERE database='%s' AND table='%s' AND active GROUP BY column ORDER BY "
                   "sum(column_data_compressed_bytes) DESC" % (db, table))


def sizes(ch, out):
    P = out.append
    raw_rows, raw_c, raw_u = table_sizes(ch, "sanzu", "flows_local")
    P("### On-disk size per table (active parts, one replica)")
    P("")
    rows = [["flows_local", "{:,}".format(raw_rows), "{:,}".format(raw_c), "%.1f" % (raw_c / raw_rows),
             "%.2f" % (raw_u / raw_c), "%.1f" % (raw_c / raw_rows)]]
    for t in ROLLUPS:
        n, c, u = table_sizes(ch, "sanzu", t)
        if n:
            rows.append([t, "{:,}".format(n), "{:,}".format(c), "%.1f" % (c / n), "%.2f" % (u / c),
                         "%.2f" % (c / raw_rows)])
    P(md(rows, ["table", "rows", "compressed bytes", "bytes / row", "compression ratio",
                "bytes per raw row covered"]))
    P("")
    P("### Per column, sanzu.flows_local")
    P("")
    P(md([[c, t, "%.2f" % (int(cb) / int(n)), "%.2f" % (int(ub) / int(cb)) if int(cb) else "-",
           "%.1f %%" % (100.0 * int(cb) / raw_c)]
          for c, t, cb, ub, n in column_sizes(ch, "sanzu", "flows_local")],
         ["column", "type", "compressed bytes / row", "compression ratio", "share of table"]))
    P("")
    for t in ROLLUPS:
        n, c, u = table_sizes(ch, "sanzu", t)
        if not n:
            continue
        P("### Per column, sanzu.%s (top 12)" % t)
        P("")
        P(md([[cn, ty, "%.2f" % (int(cb) / int(rn)), "%.2f" % (int(ub) / int(cb)) if int(cb) else "-",
               "%.1f %%" % (100.0 * int(cb) / c)]
              for cn, ty, cb, ub, rn in column_sizes(ch, "sanzu", t)[:12]],
             ["column", "type", "compressed bytes / row", "compression ratio", "share of table"]))
        P("")


def make_copy(ch, name, codecs):
    """Copy of flows_local (same engine family/ORDER BY/partition, non-replicated) with codecs."""
    ch.q("CREATE DATABASE IF NOT EXISTS sanzu_study")
    full = "sanzu_study." + name
    ch.q("DROP TABLE IF EXISTS %s SYNC" % full)
    cols = ch.rows("SELECT name, type, compression_codec FROM system.columns WHERE database='sanzu' "
                   "AND table='flows_local' ORDER BY position")
    defs = []
    for c, t, existing in cols:
        codec = codecs.get(c)
        if codec:
            defs.append("`%s` %s CODEC(%s)" % (c, t, codec))
        elif existing and c.startswith("kafka_"):
            defs.append("`%s` %s DEFAULT %s %s" % (c, t, "65535" if c == "kafka_partition"
                                                  else "18446744073709551615", existing))
        else:
            defs.append("`%s` %s" % (c, t))
    ch.q("CREATE TABLE %s (%s) ENGINE = MergeTree PARTITION BY toYYYYMMDD(time_received) "
         "ORDER BY (toStartOfFiveMinute(time_received), exporter_address, in_if_index, out_if_index)"
         % (full, ", ".join(defs)))
    ch.q("INSERT INTO %s SELECT * FROM sanzu.flows_local" % full, settings={"max_insert_threads": "4"})
    ch.q("OPTIMIZE TABLE %s FINAL" % full, settings={"alter_sync": "2"})
    return full


def codecs(ch, out, only):
    P = out.append
    base = make_copy(ch, "flows_codec_base", {})
    brows, bc, _ = table_sizes(ch, "sanzu_study", "flows_codec_base")
    bcols = {r[0]: int(r[2]) for r in column_sizes(ch, "sanzu_study", "flows_codec_base")}
    P("### Codec variants on copies of flows_local (same rows, same ORDER BY, OPTIMIZE FINAL)")
    P("")
    rows = [["base (as migrated)", "-", "{:,}".format(bc), "%.1f" % (bc / brows), "0.0 %"]]
    results = {}
    for v, spec in VARIANTS.items():
        if only and v not in only:
            continue
        full = make_copy(ch, "flows_codec_" + v, spec)
        _, c, _ = table_sizes(ch, "sanzu_study", "flows_codec_" + v)
        vc = {r[0]: int(r[2]) for r in column_sizes(ch, "sanzu_study", "flows_codec_" + v)}
        saved = sum(bcols[k] - vc[k] for k in spec)
        old = sum(bcols[k] for k in spec)
        results[v] = (c, spec)
        rows.append([v, "%d cols: %.1f -> %.1f B/row" % (len(spec), old / brows, (old - saved) / brows),
                     "{:,}".format(c), "%.1f" % (c / brows), "%+.1f %%" % ((c / bc - 1) * 100)])
        ch.q("DROP TABLE %s SYNC" % full)
    # combo: best (smallest total) variant of each column class that beats the baseline
    classes = [["times_delta_zstd", "times_dd_zstd"], ["counters_t64_zstd1", "counters_t64_zstd3", "counters_zstd3"],
               ["ipv6_zstd3"], ["ports_as_t64_zstd1", "ports_as_zstd1"], ["small_zstd1"], ["lc_zstd1"]]
    combo = {}
    for cl in classes:
        have = [v for v in cl if v in results and results[v][0] < bc]
        if have:
            combo.update(results[min(have, key=lambda v: results[v][0])][1])
    if combo and not only:
        make_copy(ch, "flows_codec_combo", combo)
        _, c, _ = table_sizes(ch, "sanzu_study", "flows_codec_combo")
        rows.append(["combo (best per class)", "%d cols" % len(combo), "{:,}".format(c),
                     "%.1f" % (c / brows), "%+.1f %%" % ((c / bc - 1) * 100)])
        P("combo = " + "; ".join("%s CODEC(%s)" % kv for kv in sorted(combo.items())))
        P("")
    P(md(rows, ["variant", "columns changed (bytes/row)", "total compressed bytes", "bytes / row",
                "total vs base"]))
    P("")
    return results


# Dashboard query set pointed at raw (Grafana macros replaced by a fixed window over the data,
# exporter = all, boundary = edge, direction = dst, topn = 10, res = 1).
BOUND = "(in_if_boundary = 'external' OR out_if_boundary = 'external')"
SCALED = "bytes * if(sampling_rate = 0, 1, sampling_rate)"
QUERIES = {
    "raw_flows": """SELECT time_received AS time, if(exporter_name = '', replaceRegexpOne(toString(exporter_address), '^::ffff:', ''), exporter_name) AS exporter,
  in_if_index, out_if_index, replaceRegexpOne(toString(src_addr), '^::ffff:', '') AS src, src_port,
  replaceRegexpOne(toString(dst_addr), '^::ffff:', '') AS dst, dst_port,
  multiIf(proto = 6, 'TCP', proto = 17, 'UDP', proto = 1, 'ICMP', toString(proto)) AS protocol,
  bytes * if(sampling_rate = 0, 1, sampling_rate) AS bytes_scaled, packets * if(sampling_rate = 0, 1, sampling_rate) AS packets_scaled,
  bytes, packets, sampling_rate, src_as, dst_as, tcp_flags, flow_type
FROM {T} WHERE time_received >= {lo} AND time_received <= {hi} ORDER BY time_received DESC LIMIT 1000""",
    "top_as": """SELECT if(dst_as = 0, '(unknown)', concat('AS', toString(dst_as))) AS label, 8 * sum(%s) / {span} AS bps
FROM {T} WHERE time_received >= {lo} AND time_received <= {hi} AND %s GROUP BY label ORDER BY bps DESC LIMIT 10""" % (SCALED, BOUND),
    "top_country": """SELECT if(dst_country = '', '(unknown)', dst_country) AS label, 8 * sum(%s) / {span} AS bps
FROM {T} WHERE time_received >= {lo} AND time_received <= {hi} AND %s GROUP BY label ORDER BY bps DESC LIMIT 10""" % (SCALED, BOUND),
    "top_prefix": """SELECT if(dst_net_name = '', '(unknown)', dst_net_name) AS label, 8 * sum(%s) / {span} AS bps,
  sum(packets * if(sampling_rate = 0, 1, sampling_rate)) / {span} AS pps, count() / {span} AS fps
FROM {T} WHERE time_received >= {lo} AND time_received <= {hi} AND %s GROUP BY label ORDER BY bps DESC LIMIT 10""" % (SCALED, BOUND),
    "top_as_series": """SELECT toStartOfInterval(time_received, INTERVAL 10 SECOND) AS time, if(dst_as = 0, '(unknown)', concat('AS', toString(dst_as))) AS label, 8 * sum(%s) / 10 AS bps
FROM {T} WHERE time_received >= {lo} AND time_received <= {hi} AND %s AND label IN (
  SELECT if(dst_as = 0, '(unknown)', concat('AS', toString(dst_as))) AS l FROM {T}
  WHERE time_received >= {lo} AND time_received <= {hi} AND %s GROUP BY l ORDER BY sum(%s) DESC LIMIT 10)
GROUP BY time, label ORDER BY time""" % (SCALED, BOUND, BOUND, SCALED),
}


def cpu_us(ch, tag):
    ch.q("SYSTEM FLUSH LOGS")
    r = ch.rows("SELECT sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']), "
                "sum(read_rows), sum(read_bytes), count() FROM system.query_log WHERE type = 'QueryFinish' "
                "AND log_comment = '%s'" % tag)[0]
    return int(r[0]), int(r[1]), int(r[2]), int(r[3])


def load1():
    return open("/proc/loadavg").read().split()[0]


def cpu_ab(ch, out, reps, a_name, b_name, inner=3):
    P = out.append
    run = "r%d" % int(time.time())  # unique log_comment prefix: query_log keeps earlier runs' rows
    A, B = "sanzu_study." + a_name, "sanzu_study." + b_name
    lo, hi = ch.rows("SELECT toUnixTimestamp(min(time_received)), toUnixTimestamp(max(time_received)) FROM " + A)[0]
    span = max(int(hi) - int(lo), 1)

    def run_queries(tbl, tag):
        for _ in range(inner if tag != "warm" else 1):
          for name, sql in QUERIES.items():
            ch.q(sql.format(T=tbl, lo="toDateTime(%s)" % lo, hi="toDateTime(%s)" % hi, span=span) + " FORMAT Null",
                 settings={"log_comment": "%s:%s" % (tag, name), "use_query_cache": "0",
                           "max_threads": "4"})

    def run_insert(src, tag):
        tgt = "sanzu_study.ins_target"
        ch.q("DROP TABLE IF EXISTS %s SYNC" % tgt)
        ch.q("CREATE TABLE %s AS %s" % (tgt, src))
        ch.q("INSERT INTO %s SELECT * FROM sanzu_study.flows_codec_base" % tgt,
             settings={"log_comment": tag, "max_threads": "2", "max_insert_threads": "2", "min_insert_block_size_rows": "100000", "min_insert_block_size_bytes": "0", "max_insert_block_size": "100000"})
        ch.q("DROP TABLE %s SYNC" % tgt)

    # warm-up (page cache), not measured
    run_queries(A, "warm"); run_queries(B, "warm")
    res = {"A": [], "B": []}
    perq = {"A": dict.fromkeys(QUERIES, 0), "B": dict.fromkeys(QUERIES, 0)}
    rows = []
    for rep in range(reps):
        order = [("A", A), ("B", B)] if rep % 2 == 0 else [("B", B), ("A", A)]
        loads = load1()
        for side, tbl in order:
            run_queries(tbl, run + "ab%d%s" % (rep, side))
            run_insert(tbl, run + "ins%d%s" % (rep, side))
        for side, tbl in order:
            q_cpu = sum(cpu_us(ch, run + "ab%d%s:%s" % (rep, side, n))[0] for n in QUERIES)
            q_rows = sum(cpu_us(ch, run + "ab%d%s:%s" % (rep, side, n))[1] for n in QUERIES)
            q_bytes = sum(cpu_us(ch, run + "ab%d%s:%s" % (rep, side, n))[2] for n in QUERIES)
            for n in QUERIES:
                perq[side][n] += cpu_us(ch, run + "ab%d%s:%s" % (rep, side, n))[0]
            i_cpu = cpu_us(ch, run + "ins%d%s" % (rep, side))[0]
            res[side].append((q_cpu, q_rows, q_bytes, i_cpu))
        rows.append((rep, "A,B" if rep % 2 == 0 else "B,A", loads, load1()))
    P("### CPU A/B: A = %s, B = %s (%d paired alternating reps; CPU = user + system microseconds)" % (a_name, b_name, reps))
    P("")
    hdr = ["rep", "order", "load1 before", "load1 after", "A query-set CPU ms", "B query-set CPU ms",
           "B/A", "A INSERT CPU ms", "B INSERT CPU ms", "B/A"]
    tab = []
    for (rep, order, l0, l1), a, b in zip(rows, res["A"], res["B"]):
        tab.append([rep + 1, order, l0, l1, "%.0f" % (a[0] / 1000), "%.0f" % (b[0] / 1000), "%.3f" % (b[0] / a[0]),
                    "%.0f" % (a[3] / 1000), "%.0f" % (b[3] / 1000), "%.3f" % (b[3] / a[3])])
    P(md(tab, hdr))
    P("")
    mq = sum(b[0] for b in res["B"]) / sum(a[0] for a in res["A"])
    mi = sum(b[3] for b in res["B"]) / sum(a[3] for a in res["A"])
    rq = sorted(b[0] / a[0] for a, b in zip(res["A"], res["B"]))
    ri = sorted(b[3] / a[3] for a, b in zip(res["A"], res["B"]))
    med = lambda v: v[len(v) // 2] if len(v) % 2 else (v[len(v) // 2 - 1] + v[len(v) // 2]) / 2
    P("Each rep runs the 5-query set %d times per side. Query-set CPU B/A: sum over reps %.3f, median of reps %.3f "
      "(min %.3f, max %.3f). INSERT CPU B/A: sum %.3f, median %.3f (min %.3f, max %.3f). read_rows A %d / B %d, "
      "read_bytes (uncompressed) A %d / B %d per query-set run." % (
          inner, mq, med(rq), rq[0], rq[-1], mi, med(ri), ri[0], ri[-1],
          res["A"][0][1] // inner, res["B"][0][1] // inner, res["A"][0][2] // inner, res["B"][0][2] // inner))
    P("")
    P("Per query, CPU summed over all reps (B/A): " + "; ".join(
        "%s %.0f -> %.0f ms (%.2f)" % (n, perq["A"][n] / 1000, perq["B"][n] / 1000, perq["B"][n] / max(perq["A"][n], 1))
        for n in QUERIES) + ".")
    P("")
    P("Thresholds: query set <= 1.05, INSERT <= 1.10.")
    P("")


def combos(ch, out, spec):
    """spec 'name=v1+v2;name2=v3': build sanzu_study.flows_codec_<name> from the union of variants."""
    P = out.append
    brows, bc, _ = table_sizes(ch, "sanzu_study", "flows_codec_base")
    rows = []
    for item in spec.split(";"):
        name, vs = item.split("=")
        codecs_ = {}
        for v in vs.split("+"):
            codecs_.update(VARIANTS[v])
        make_copy(ch, "flows_codec_" + name, codecs_)
        _, c, _ = table_sizes(ch, "sanzu_study", "flows_codec_" + name)
        rows.append([name, vs.replace("+", " + "), "{:,}".format(c), "%.1f" % (c / brows), "%+.1f %%" % ((c / bc - 1) * 100)])
    P(md(rows, ["candidate", "variants", "total compressed bytes", "bytes / row", "total vs base"]))
    P("")


def sketch(ch, out, source, ns, window_ns):
    """Size of the T10 sketch tables (flows_distinct_{5m,1h}_local) per sketch row and per raw row covered.
    N raw rows from `source` are re-stamped uniformly into ONE window (seconds) 60 days ahead, so the MVs
    fire; a 300 s window makes one 5m bucket and one 1h bucket of N rows, a 3600 s window one 1h bucket of
    N rows and 12 5m buckets of N/12. After OPTIMIZE FINAL the partition's rows and compressed bytes are
    read from system.parts and the partition is dropped. Run on an idle stack."""
    P = out.append
    total = int(ch.q("SELECT count() FROM %s" % source))
    t0 = int(ch.q("SELECT toUnixTimestamp(toStartOfDay(now()) + INTERVAL 60 DAY)"))
    rows = []
    for window, n in window_ns:
        if n > total:
            continue
        mod = max(1, round(total / n))
        for tbl in ("flows_local", "flows_distinct_5m_local", "flows_distinct_1h_local"):
            if int(ch.q("SELECT count() FROM sanzu.%s WHERE time_received >= now() + INTERVAL 45 DAY" % tbl)):
                sys.exit("sanzu.%s already holds far-future rows: refusing" % tbl)
        ch.q("INSERT INTO sanzu.flows_local SELECT * REPLACE (toDateTime(%d + sipHash64(cityHash64(*)) %% %d) AS time_received) "
             "FROM %s WHERE cityHash64(*) %% %d = 0" % (t0, window, source, mod),
             settings={"max_insert_threads": "1", "max_insert_block_size": "50000", "min_insert_block_size_rows": "50000",
                       "min_insert_block_size_bytes": "0", "max_threads": "2"})
        raw = int(ch.q("SELECT count() FROM sanzu.flows_local WHERE time_received >= %d" % t0))
        cells = []
        for tier in ("5m", "1h"):
            tbl = "sanzu.flows_distinct_%s_local" % tier
            ch.q("OPTIMIZE TABLE %s FINAL" % tbl, settings={"alter_sync": "2"})
            r = ch.rows("SELECT count() FROM %s WHERE time_received >= %d" % (tbl, t0))[0]
            nrows = int(r[0])
            pk = ch.q("SELECT partition_key FROM system.tables WHERE database='sanzu' AND name='flows_distinct_%s_local'" % tier)
            pv = ch.q("SELECT %s FROM (SELECT toDateTime(%d) AS time_received)" % (pk, t0))
            b = int(ch.q("SELECT sum(bytes_on_disk) FROM system.parts WHERE database='sanzu' AND table='flows_distinct_%s_local' "
                         "AND active AND partition = '%s'" % (tier, pv)))
            cells.append((tier, nrows, b))
        for tbl in ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local", "flows_distinct_5m_local", "flows_distinct_1h_local"):
            pk = ch.q("SELECT partition_key FROM system.tables WHERE database='sanzu' AND name='%s'" % tbl)
            pv = ch.q("SELECT %s FROM (SELECT toDateTime(%d) AS time_received)" % (pk, t0))
            ch.q("ALTER TABLE sanzu.%s DROP PARTITION %s" % (tbl, pv), settings={"alter_sync": "2"})
        for tier, nrows, b in cells:
            buckets = (window // 300 if tier == "5m" else 1)
            rows.append([tier, "%d s window" % window, "{:,}".format(raw), buckets, "{:,}".format(nrows),
                         "%.4f" % (nrows / raw), "{:,}".format(b), "%.0f" % (b / max(nrows, 1)), "%.2f" % (b / raw),
                         "%.0f" % (raw / buckets)])
    P("### Sketch tables (T10): rows and bytes per raw row covered")
    P("")
    P(md(rows, ["tier", "window", "raw rows", "buckets", "sketch rows", "rows per raw row", "bytes on disk",
                "bytes / sketch row", "bytes per raw row", "flows per bucket"]))
    P("")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    env = envfile()
    ap.add_argument("--url", default="http://127.0.0.1:%s/" % env.get("CLICKHOUSE_HTTP_PORT", "8123"))
    ap.add_argument("--sizes", action="store_true")
    ap.add_argument("--codecs", action="store_true")
    ap.add_argument("--cpu", action="store_true")
    ap.add_argument("--optimize", action="store_true")
    ap.add_argument("--sketch", action="store_true", help="size flows_distinct_{5m,1h}_local at several N (needs 0211, idle stack)")
    ap.add_argument("--source", default="sanzu_study.enr_raw", help="--sketch: raw rows to re-stamp")
    ap.add_argument("--combos", default="", help="build candidates 'name=v1+v2;name2=v3' (needs the base copy from --codecs)")
    ap.add_argument("--variants", default="", help="comma list of variants (default all)")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--inner", type=int, default=3, help="--cpu: query-set repetitions per side per rep")
    ap.add_argument("--a", default="flows_codec_base", help="--cpu: baseline copy (sanzu_study.<name>)")
    ap.add_argument("--b", default="flows_codec_combo", help="--cpu: candidate copy (sanzu_study.<name>)")
    ap.add_argument("--out")
    a = ap.parse_args()
    if not (a.sizes or a.codecs or a.cpu or a.combos or a.sketch):
        a.sizes = True
    ch = CH(a.url)
    out = []
    if a.optimize:
        optimize(ch, ["sanzu.flows_local"] + ["sanzu." + t for t in ROLLUPS])
    if a.sizes:
        sizes(ch, out)
    if a.codecs:
        codecs(ch, out, [v for v in a.variants.split(",") if v])
    if a.sketch:
        sketch(ch, out, a.source, None, [(300, 10000), (300, 100000), (300, 300000), (300, 1000000), (300, 3000000), (3600, 3000000)])
    if a.combos:
        combos(ch, out, a.combos)
    if a.cpu:
        cpu_ab(ch, out, a.reps, a.a, a.b, a.inner)
    text = "\n".join(out)
    print(text)
    if a.out:
        open(a.out, "w").write(text + "\n")


if __name__ == "__main__":
    main()
