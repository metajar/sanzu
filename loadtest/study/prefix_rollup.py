#!/usr/bin/env python3
"""T12: prefix talkers 1h rollup, size study (docs/benchmarks/prefix-talkers.md).

python3 stdlib + the ClickHouse HTTP interface (port from ./.env CLICKHOUSE_HTTP_PORT).

The candidate rollup (migration 0213, only if kept) is a 1h SummingMergeTree keyed by
(hour, exporter_address, in_if_boundary, out_if_boundary, sampling_rate, src_prefix, dst_prefix) with the
prefix a /24 for IPv4 (IPv4-mapped IPv6) and a /48 for native IPv6, summing bytes, packets, flow_count.

Keep threshold (stated before measuring): keep only if the on-disk bytes per day of the rollup are <= 5 % of
the flows_local bytes per day at 50,000 flows/s with the zipf defaults.

Subcommands:
  prep      random-order scratch copy of the raw table with the key hash (per-N study input)
  ratio     rollup rows per raw row vs N (flows per hourly bucket): measured on random chunks, power-law fit on the
            last 3 points with a hold-out check, extrapolated to 1k / 10k / 50k / 200k flows/s (method of
            docs/benchmarks/rollup-ratio.md: flows are iid, so only N = flows/s x 3600 matters)
  bytes     build the real rollup table from raw rows stamped into ONE hour, OPTIMIZE FINAL, report bytes per row
  verdict   combine ratio + bytes + raw bytes per flow into bytes/day at 50k flows/s and the keep / drop decision
"""
import argparse
import json
import math
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DB = "sanzu_study"
V4 = "src_addr >= toIPv6('::ffff:0.0.0.0') AND src_addr <= toIPv6('::ffff:255.255.255.255')"


def pfx(col):
    """/24 for IPv4-mapped, /48 for native IPv6; total (no throwing case): all-zero and odd inputs map to ::/48."""
    v4 = V4.replace("src_addr", col)
    return "IPv6CIDRToRange(%s, if(%s, 120, 48)).1" % (col, v4)


def port():
    p = os.environ.get("CLICKHOUSE_HTTP_PORT")
    if not p:
        with open(os.path.join(ROOT, ".env")) as f:
            m = re.search(r"^CLICKHOUSE_HTTP_PORT=(\d+)", f.read(), re.M)
            p = m.group(1) if m else "8123"
    return p


def ch(sql, settings=None, fmt=None):
    params = {"database": DB}
    params.update(settings or {})
    if fmt:
        sql = sql.rstrip().rstrip(";") + " FORMAT " + fmt
    url = "http://127.0.0.1:%s/?%s" % (port(), urllib.parse.urlencode(params))
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=sql.encode()), timeout=7200) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        raise SystemExit("ClickHouse error: %s\n%s" % (e.read().decode()[:800], sql[:300]))


def rows(sql, **kw):
    out = ch(sql, fmt="JSONCompact", **kw)
    return json.loads(out)["data"] if out.strip() else []


def one(sql):
    return rows(sql)[0][0]


def fit_loglog(pts):
    xs = [math.log(n) for n, _ in pts]
    ys = [math.log(g) for _, g in pts]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    a = my - b * mx
    return a, b, [math.exp(y - (a + b * x)) - 1 for x, y in zip(xs, ys)]


def cmd_prep(a):
    ch("DROP TABLE IF EXISTS %s.pfx_src" % DB)
    ch("CREATE TABLE %s.pfx_src ENGINE = MergeTree ORDER BY r AS SELECT cityHash64(*) AS r, time_received, "
       "exporter_address, in_if_boundary, out_if_boundary, sampling_rate, src_addr, dst_addr, bytes, packets, "
       "cityHash64(exporter_address, in_if_boundary, out_if_boundary, sampling_rate, %s, %s) AS k, "
       "cityHash64(exporter_address, in_if_boundary, out_if_boundary, sampling_rate) AS k_nopfx, "
       "%s AS sp, %s AS dp FROM %s.%s" % (DB, pfx("src_addr"), pfx("dst_addr"), pfx("src_addr"), pfx("dst_addr"), DB, a.source),
       settings={"max_insert_threads": 4})
    print("prepared %s.pfx_src: %d rows" % (DB, one("SELECT count() FROM %s.pfx_src" % DB)))


def cmd_ratio(a):
    total = one("SELECT count() FROM %s.pfx_src" % DB)
    grid = [n for n in (1000, 10000, 100000, 300000, 1000000) if n < total] + [total]
    pts = []  # (N, mean groups over disjoint chunks)
    print("Measured: rollup rows (uniqExact key) per N flows, mean over up to %d disjoint random chunks" % a.reps)
    print("%12s %6s %14s %14s %12s" % ("N flows", "chunks", "rows (mean)", "rows/raw row", "chunk spread"))
    for n in grid:
        k = max(1, min(a.reps, total // n))
        gs = [one("SELECT uniqExact(k) FROM (SELECT k FROM %s.pfx_src ORDER BY r LIMIT %d OFFSET %d)" % (DB, n, i * n))
              for i in range(k)]
        mean = sum(gs) / len(gs)
        pts.append((n, mean))
        print("%12d %6d %14.1f %14.4f %12s" % (n, k, mean, mean / n, "%.2f %%" % (100 * (max(gs) - min(gs)) / mean)))
    # halves check of the iid assumption: disjoint halves give the same ratio at the same N
    h = total // 2
    g1 = one("SELECT uniqExact(k) FROM (SELECT k FROM %s.pfx_src ORDER BY r LIMIT %d)" % (DB, h))
    g2 = one("SELECT uniqExact(k) FROM (SELECT k FROM %s.pfx_src ORDER BY r LIMIT %d OFFSET %d)" % (DB, h, h))
    print("iid check, two disjoint halves of %d rows: %d vs %d groups (%.2f %% apart)" % (h, g1, g2, 100 * abs(g1 - g2) / max(g1, g2)))
    fa, fb, res = fit_loglog(pts[-3:])
    print("\nModel: power law groups(N) = exp(%.3f) * N^%.4f fitted on the last 3 measured points" % (fa, fb))
    print("Residuals on those 3 points (measured/fitted - 1): " + ", ".join("%+.2f %%" % (100 * r) for r in res))
    print("Hold-out (predict each of the larger points from the 3 below it):")
    for k in range(3, len(pts)):
        a2, b2, _ = fit_loglog(pts[k - 3:k])
        n, g = pts[k]
        pred = math.exp(a2 + b2 * math.log(n))
        print("  N=%d: measured %.0f, predicted %.0f (%+.1f %%, exponent %.3f)" % (n, g, pred, 100 * (pred / g - 1), b2))
    print("\nExtrapolated (power law, EXTRAPOLATED beyond N=%d, capped at N rows):" % total)
    print("%10s %14s %16s %14s" % ("flows/s", "N = flows/h", "rollup rows/h", "rows/raw row"))
    out = {}
    for rate in (1000, 10000, 50000, 200000):
        n = rate * 3600
        g = min(float(n), math.exp(fa + fb * math.log(n)))
        out[rate] = g / n
        print("%10d %14d %16.0f %14.4f%s" % (rate, n, g, g / n, "" if n <= total else "  (extrap.)"))
    # saturation sanity: distinct key components bound the pairs
    sp, dp, pairs = (one("SELECT uniqExact(sp) FROM %s.pfx_src" % DB), one("SELECT uniqExact(dp) FROM %s.pfx_src" % DB),
                     one("SELECT uniqExact(k) FROM %s.pfx_src" % DB))
    print("\nAll %d rows: %d distinct src prefixes, %d distinct dst prefixes, %d distinct keys; the power law keeps "
          "growing, the true curve saturates (see Limits)." % (total, sp, dp, pairs))
    f1 = one("SELECT countIf(c = 1) FROM (SELECT k, count() c FROM %s.pfx_src GROUP BY k)" % DB)
    print("Good-Turing check at N=%d: %d keys seen exactly once = %.1f %% of the draws, so the next flow opens a new "
          "rollup row with probability about %.2f: the pair space is far from saturated." % (total, f1, 100 * f1 / total, f1 / total))
    json.dump({"fit": [fa, fb], "ratio": out}, open(a.json, "w")) if a.json else None


def cmd_bytes(a):
    """Real rollup table: all source rows stamped into one hour, same engine/ORDER BY as the candidate migration."""
    ch("DROP TABLE IF EXISTS %s.pfx_rollup" % DB)
    ch("CREATE TABLE %s.pfx_rollup (time_received DateTime, exporter_address IPv6, in_if_boundary LowCardinality(String), "
       "out_if_boundary LowCardinality(String), sampling_rate UInt64, src_prefix IPv6, dst_prefix IPv6, "
       "bytes UInt64, packets UInt64, flow_count UInt64) ENGINE = SummingMergeTree((bytes, packets, flow_count)) "
       "PARTITION BY toYYYYMM(time_received) ORDER BY (time_received, exporter_address, in_if_boundary, out_if_boundary, "
       "sampling_rate, src_prefix, dst_prefix)" % DB)
    srcsql = ("SELECT toStartOfHour(time_received) + 0 AS time_received, exporter_address, in_if_boundary, out_if_boundary, "
              "sampling_rate, %s AS src_prefix, %s AS dst_prefix, sum(bytes), sum(packets), count() FROM %s.%s "
              "GROUP BY ALL" % (pfx("src_addr"), pfx("dst_addr"), DB, a.source))
    if a.one_hour:
        srcsql = srcsql.replace("toStartOfHour(time_received) + 0", "toDateTime('2026-11-24 10:00:00')").replace(
            "GROUP BY ALL", "GROUP BY exporter_address, in_if_boundary, out_if_boundary, sampling_rate, src_prefix, dst_prefix")
    ch("INSERT INTO %s.pfx_rollup %s SETTINGS max_insert_block_size = 1000000, max_threads = 4" % (DB, srcsql))
    ch("OPTIMIZE TABLE %s.pfx_rollup FINAL" % DB)
    r = rows("SELECT sum(rows), sum(data_compressed_bytes), sum(data_uncompressed_bytes) FROM system.parts "
             "WHERE database = '%s' AND table = 'pfx_rollup' AND active" % DB)[0]
    raw = rows("SELECT count() FROM %s.%s" % (DB, a.source))[0][0]
    n, comp = int(r[0]), int(r[1])
    print("source %s: %d raw rows -> %d rollup rows (%.4f per raw row; one hour = %s)" % (a.source, int(raw), n, n / int(raw), a.one_hour))
    print("rollup on disk: %d bytes compressed, %.2f B per rollup row, %.3f B per raw row covered (uncompressed %.1f B/row)" % (
        comp, comp / n, comp / int(raw), int(r[2]) / n))
    for name, b in rows("SELECT column, sum(column_data_compressed_bytes) FROM system.parts_columns WHERE database = '%s' "
                        "AND table = 'pfx_rollup' AND active GROUP BY column ORDER BY 2 DESC" % DB):
        print("   %-18s %10d B  %6.2f B/row" % (name, int(b), int(b) / n))


def cmd_verdict(a):
    ratio = a.rows_per_raw
    raw_bpr = float(a.raw_bytes_per_row)
    flows_day = a.rate * 86400
    raw_day = flows_day * raw_bpr
    roll_day = flows_day * ratio * a.rollup_bytes_per_row
    print("flows/day at %d/s: %.3e; flows_local %.2f B/row -> %.1f GB/day" % (a.rate, flows_day, raw_bpr, raw_day / 1e9))
    print("rollup: %.4f rows per raw row x %.2f B/row -> %.2f GB/day = %.2f %% of flows_local per day (threshold 5 %%)" % (
        ratio, a.rollup_bytes_per_row, roll_day / 1e9, 100 * roll_day / raw_day))
    print("a year of rollup = %.1f GB = %.2f x the 15 days of raw (%.1f GB)" % (roll_day * 365 / 1e9, roll_day * 365 / (raw_day * 15), raw_day * 15 / 1e9))
    print("DECISION:", "KEEP" if roll_day <= 0.05 * raw_day else "DO NOT KEEP")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("prep")
    p.add_argument("--source", default="src")
    p.set_defaults(fn=cmd_prep)
    p = sub.add_parser("ratio")
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--json")
    p.set_defaults(fn=cmd_ratio)
    p = sub.add_parser("bytes")
    p.add_argument("--source", default="src")
    p.add_argument("--one-hour", action="store_true", help="stamp every source row into one hour (N = all rows)")
    p.set_defaults(fn=cmd_bytes)
    p = sub.add_parser("verdict")
    p.add_argument("--rows-per-raw", type=float, required=True)
    p.add_argument("--rollup-bytes-per-row", type=float, required=True)
    p.add_argument("--raw-bytes-per-row", type=float, required=True)
    p.add_argument("--rate", type=int, default=50000)
    p.set_defaults(fn=cmd_verdict)
    a = ap.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
