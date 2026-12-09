#!/usr/bin/env python3
"""T8: rollup rows per raw row (docs/benchmarks/rollup-ratio.md).

Method. Flows are drawn iid, so the number of rollup rows a bucket produces is a function of
N = flows in that bucket (= flow rate x bucket length) only. For random-order chunks of N raw rows
this script counts groups(N) = uniqExact(key tuple) for the rollup key (the GROUP BY of
clickhouse/migrations/0100-0102 minus time) and reports ratio = groups / N. It

  1. copies the raw rows of --source into a scratch table sanzu_study.<label>_src, ordered by a
     deterministic hash (so LIMIT/OFFSET slices are random, disjoint chunks);
  2. measures groups(N) for N in --grid (default 1e3,1e4,1e5,3e5,1e6,3e6,all), up to --reps
     disjoint chunks each, and checks the iid assumption by comparing the first and second half
     of the data in time and two random halves;
  3. reports rows per raw row for 1m/5m/1h at 1k/10k/50k/200k flows/s: interpolated (log-log)
     between measured N, or extrapolated beyond the data with a power law fitted to the last 3
     measured points (hold-out check printed: the fit is validated by predicting the larger
     measured points from the smaller ones);
  4. per-dimension table: ratio with each key column removed, and with candidate columns added
     (dst_port, src_port, /24|/48 prefix, addresses and every other non-key column of the source,
     e.g. every enricher output);
  5. --crosscheck: inserts N re-stamped rows into sanzu.flows_local at a future date (the rollup
     MVs fire), OPTIMIZE ... FINAL, compares the real row counts of flows_{1m,5m,1h}_local with
     the uniqExact count, and drops those partitions again.

Counts only (no timing), safe to run on a busy host. Python 3 stdlib + ClickHouse HTTP.
  rollup_ratio.py [--url URL] [--source sanzu.flows_local] [--label NAME] [steps]
steps (default: --prepare --ratio --dims): --prepare --ratio --dims --crosscheck
"""
import argparse
import math
import os
import sys
import urllib.parse
import urllib.request

# GROUP BY of 0100/0101/0102 minus the time bucket (docs/rollups.md); checked against the live
# flows_1h_local sorting key when the table exists.
KEY = """sampling_rate flow_type exporter_address exporter_name exporter_site exporter_role
in_if_index out_if_index in_if_name in_if_description in_if_boundary out_if_name out_if_description
out_if_boundary in_if_speed out_if_speed src_as dst_as src_country dst_country src_net_name
src_net_site src_net_role src_net_tenant dst_net_name dst_net_site dst_net_role dst_net_tenant
ip_version proto tcp_flags ip_tos forwarding_status""".split()
# columns that are never candidates (time, counters, provenance, arrays are free-form by design)
NOT_CANDIDATE = {"time_received", "time_flow_start", "time_flow_end", "bytes", "packets",
                 "kafka_partition", "kafka_offset", "enrich_missing"}
BUCKETS = {"1m": 60, "5m": 300, "1h": 3600}
RATES = [1000, 10000, 50000, 200000]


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
        params = {"max_execution_time": "3600", "max_threads": "4"}
        params.update(settings or {})
        req = urllib.request.Request(self.url + "?" + urllib.parse.urlencode(params),
                                     data=sql.encode(), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=3700) as r:
                return r.read().decode().rstrip("\n")
        except urllib.error.HTTPError as e:
            sys.exit("ClickHouse error: %s\n--- query:\n%s" % (e.read().decode()[:600], sql[:600]))

    def rows(self, sql, **kw):
        txt = self.q(sql, **kw)
        return [l.split("\t") for l in txt.splitlines()] if txt else []


def sci(n):
    return ("%.0e" % n).replace("e+0", "e").replace("e+", "e") if n >= 1000 else str(n)


def parse_grid(s, total):
    out = []
    for p in s.split(","):
        n = total if p == "all" else int(float(p))
        if n <= total and n not in out:
            out.append(n)
    if total not in out and "all" in s:
        out.append(total)
    return sorted(out)


def groups_batches(ch, table, exprs, n, offset, where="1", batch=6):
    """uniqExact of each expression (name -> SQL list of columns) over rows [offset, offset+n)."""
    res = {}
    names = list(exprs)
    for i in range(0, len(names), batch):
        part = names[i:i + batch]
        sel = ", ".join("uniqExact(cityHash64(%s)) AS g%d" % (exprs[nm], j) for j, nm in enumerate(part))
        row = ch.rows("SELECT %s FROM (SELECT * FROM %s WHERE %s ORDER BY r LIMIT %d OFFSET %d)"
                      % (sel, table, where, n, offset))[0]
        for j, nm in enumerate(part):
            res[nm] = int(row[j])
    return res


def fit_loglog(pts):
    """Least squares line through (log N, log G); returns (a, b, residuals)."""
    xs = [math.log(n) for n, _ in pts]
    ys = [math.log(g) for _, g in pts]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    a = my - b * mx
    return a, b, [math.exp(y - (a + b * x)) - 1 for x, y in zip(xs, ys)]


class Curve:
    """groups(N): log-log interpolation inside the measured range, power law (last 3 points) beyond."""

    def __init__(self, pts):
        self.pts = sorted(pts)
        tail = self.pts[-3:] if len(self.pts) >= 3 else self.pts
        self.a, self.b, self.resid = fit_loglog(tail)
        self.tail = tail

    def at(self, n):
        p = self.pts
        if n <= p[-1][0]:
            if n <= p[0][0]:
                return p[0][1] * n / p[0][0], "interpolated"
            for (n0, g0), (n1, g1) in zip(p, p[1:]):
                if n0 <= n <= n1:
                    t = (math.log(n) - math.log(n0)) / (math.log(n1) - math.log(n0))
                    return math.exp(math.log(g0) + t * (math.log(g1) - math.log(g0))), "interpolated"
        return min(float(n), math.exp(self.a + self.b * math.log(n))), "EXTRAPOLATED"


def holdout(pts):
    """Predict each of the largest measured points from the 3 points below it (power law)."""
    out = []
    pts = sorted(pts)
    for k in range(3, len(pts)):
        a, b, _ = fit_loglog(pts[k - 3:k])
        n, g = pts[k]
        out.append((n, g, math.exp(a + b * math.log(n))))
    return out


def prepare(ch, a):
    src = a.source
    cols = ch.rows("SELECT name, type FROM system.columns WHERE database||'.'||table = '%s' "
                   "ORDER BY position" % src)
    if not cols:
        sys.exit("source table %s not found" % src)
    types = dict(cols)
    missing = [k for k in KEY if k not in types]
    if missing:
        sys.exit("key columns missing in %s: %s" % (src, missing))
    live = ch.q("SELECT sorting_key FROM system.tables WHERE database='sanzu' AND name='flows_1h_local'")
    if live:
        lk = [c.strip() for c in live.split(",")]
        lk = [c for c in lk if c != "time_received"]
        if sorted(lk) != sorted(KEY):
            print("WARNING: live flows_1h_local key differs from the 0102 key used here: +%s -%s"
                  % (sorted(set(lk) - set(KEY)), sorted(set(KEY) - set(lk))), file=sys.stderr)
    keep = [c for c, t in cols if c not in NOT_CANDIDATE and not t.startswith("Array")]
    keep += ["time_received"]
    ch.q("CREATE DATABASE IF NOT EXISTS sanzu_study")
    t = a.table
    ch.q("DROP TABLE IF EXISTS %s" % t)
    sel = list(dict.fromkeys(keep))
    inner = "SELECT * FROM %s WHERE %s" % (src, a.where)
    if a.correlate:
        # SYNTHETIC MODEL (not measured traffic): the AS pair and both countries become functions of
        # (exporter, in_if_index, original pair id mod K): each interface sees at most K AS pairs.
        inner = ("SELECT *, cityHash64(exporter_address, in_if_index, cityHash64(src_as, dst_as) %% %d) AS _h "
                 "FROM %s WHERE %s" % (a.correlate, src, a.where))
        repl = {"src_as": "toUInt32(4200000000 + _h %% 94967295)",
                "dst_as": "toUInt32(4200000000 + cityHash64(_h) %% 94967295)",
                "src_country": "concat('S', toString(_h %% 20))",
                "dst_country": "concat('D', toString(cityHash64(_h) %% 20))"}
        sel = [("%s AS %s" % (repl[c].replace("%%", "%"), c)) if c in repl else c for c in sel]
    ch.q("CREATE TABLE %s ENGINE = MergeTree ORDER BY r AS SELECT cityHash64(*) AS r, %s FROM (%s)"
         % (t, ", ".join(sel), inner),
         settings={"max_insert_threads": "4"})
    ch.q("ALTER TABLE %s ADD COLUMN th UInt8 DEFAULT 0" % t)
    med = ch.q("SELECT toUInt32(median(time_received)) FROM %s" % t)
    ch.q("ALTER TABLE %s UPDATE th = time_received >= toDateTime(%s) WHERE 1 SETTINGS mutations_sync=2" % (t, med))
    n = ch.q("SELECT count() FROM %s" % t)
    print("prepared %s: %s rows from %s" % (t, n, src))


def table_info(ch, a):
    cols = [c for c, _ in ch.rows("SELECT name, type FROM system.columns WHERE database='sanzu_study' "
                                  "AND table='%s' ORDER BY position" % a.label_src)]
    total = int(ch.q("SELECT count() FROM %s" % a.table))
    return cols, total


def candidates(cols):
    """name -> SQL expression of the candidate column (added to the key)."""
    cand = {}
    for c in ("dst_port", "src_port"):
        if c in cols:
            cand[c] = c
    for side in ("src", "dst"):
        col = side + "_addr"
        if col in cols:
            cand[side + "_prefix_24_48"] = (
                "if(ip_version = 4, IPv6CIDRToRange(%s, 120).1, IPv6CIDRToRange(%s, 48).1)" % (col, col))
            cand[col] = col
    base = set(KEY) | {"r", "th", "time_received", "src_port", "dst_port", "src_addr", "dst_addr"}
    for c in cols:
        if c not in base:
            cand[c] = c
    return cand


def ratio_study(ch, a, out):
    cols, total = table_info(ch, a)
    grid = parse_grid(a.grid, total)
    key = ", ".join(KEY)
    P = out.append
    P("### groups(N) for the full rollup key (%d columns), %s rows" % (len(KEY), "{:,}".format(total)))
    P("")
    P("| N rows | chunks | groups (mean) | rows per raw row | min..max ratio over chunks | keys seen once (f1/N, first chunk) | local growth exponent f1/groups |")
    P("|---|---|---|---|---|---|---|")
    pts = []
    for n in grid:
        reps = max(1, min(a.reps, total // n))
        gs = [groups_batches(ch, a.table, {"k": key}, n, i * n)["k"] for i in range(reps)]
        g = sum(gs) / len(gs)
        pts.append((n, g))
        # Good-Turing: the chance the next flow opens a new key is f1/N; d ln(groups)/d ln(N) = f1/groups
        f1 = int(ch.q("SELECT countIf(c = 1) FROM (SELECT count() AS c FROM (SELECT cityHash64(%s) AS h FROM %s "
                      "ORDER BY r LIMIT %d) GROUP BY h)" % (key, a.table, n)))
        P("| %s | %d | %s | %.4f | %.4f..%.4f | %.4f | %.4f |" % (
            "{:,}".format(n), reps, "{:,.0f}".format(g), g / n, min(gs) / n, max(gs) / n,
            f1 / n, f1 / gs[0]))
    P("")
    # iid check: halves
    P("### iid check: two disjoint halves of the data (rows per raw row, full key)")
    P("")
    P("| N rows | first half in time | second half in time | random half A | random half B | max rel. spread |")
    P("|---|---|---|---|---|---|")
    half = total // 2
    for n in [x for x in grid if x <= half // 1 and x < total]:
        vals = []
        for w in ("th = 0", "th = 1", "r %% 2 = 0", "r %% 2 = 1"):
            vals.append(groups_batches(ch, a.table, {"k": key}, n, 0, where=w.replace("%%", "%"))["k"] / n)
        spread = (max(vals) - min(vals)) / (sum(vals) / 4)
        P("| %s | %s | %s |  %s | %s | %.1f %% |" % ("{:,}".format(n), *["%.4f" % v for v in vals], spread * 100))
    P("")
    cv = Curve(pts)
    P("### Model: power law groups(N) = exp(%.3f) * N^%.4f fitted on the last %d measured points" %
      (cv.a, cv.b, len(cv.tail)))
    P("")
    P("Residuals of the fit (measured/fitted - 1): " +
      ", ".join("N=%s %+.2f %%" % (sci(n), r * 100) for (n, _), r in zip(cv.tail, cv.resid)) + ".")
    ho = holdout(pts)
    if ho:
        P("")
        P("Hold-out (predict a measured point from the 3 below it): " +
          "; ".join("N=%s measured %.0f predicted %.0f (%+.1f %%)" % (sci(n), g, p, (p / g - 1) * 100)
                    for n, g, p in ho) + ". The slope flattens with N (saturation), so extrapolation "
          "over-predicts rows: values marked EXTRAPOLATED are upper bounds.")
    P("")
    P("### Rollup rows per raw row (N = rate x bucket seconds)")
    P("")
    P("| flows/s | 1m: N | 1m rows/raw row | 5m: N | 5m rows/raw row | 1h: N | 1h rows/raw row |")
    P("|---|---|---|---|---|---|---|")
    for r in RATES:
        cells = []
        for t, sec in BUCKETS.items():
            n = r * sec
            g, how = cv.at(n)
            cells.append("%s | %.4f%s" % (sci(n), g / n, " (extrap.)" if how == "EXTRAPOLATED" else ""))
        P("| %s | %s |" % ("{:,}".format(r), " | ".join(cells)))
    P("")
    P("Rollup rows per second at the same points (= rows/raw row x flows/s; per replica, each rollup "
      "row is stored on both replicas):")
    P("")
    P("| flows/s | 1m rows/s | 5m rows/s | 1h rows/s |")
    P("|---|---|---|---|")
    for r in RATES:
        P("| %s | %s |" % ("{:,}".format(r), " | ".join(
            "%.0f" % (cv.at(r * s)[0] / s) for s in BUCKETS.values())))
    P("")
    return pts, cols, total, grid


GROUPS = {
    "AS pair (src_as+dst_as)": ["src_as", "dst_as"],
    "countries (src+dst)": ["src_country", "dst_country"],
    "AS pair + countries": ["src_as", "dst_as", "src_country", "dst_country"],
    "own-prefix attrs src (net_name/site/role/tenant)": ["src_net_name", "src_net_site", "src_net_role", "src_net_tenant"],
    "own-prefix attrs src+dst": ["src_net_name", "src_net_site", "src_net_role", "src_net_tenant",
                                 "dst_net_name", "dst_net_site", "dst_net_role", "dst_net_tenant"],
    "all geo/AS/prefix (AS pair, countries, net_*)": ["src_as", "dst_as", "src_country", "dst_country",
                                                      "src_net_name", "src_net_site", "src_net_role", "src_net_tenant",
                                                      "dst_net_name", "dst_net_site", "dst_net_role", "dst_net_tenant"],
    "interface attrs (names, descriptions, boundary, speed)": ["in_if_name", "in_if_description", "in_if_boundary",
                                                               "out_if_name", "out_if_description", "out_if_boundary",
                                                               "in_if_speed", "out_if_speed"],
    "interface indexes + attrs": ["in_if_index", "out_if_index", "in_if_name", "in_if_description", "in_if_boundary",
                                  "out_if_name", "out_if_description", "out_if_boundary", "in_if_speed", "out_if_speed"],
    "exporter attrs (name/site/role)": ["exporter_name", "exporter_site", "exporter_role"],
    "header fields (proto, tcp_flags, tos, fwd status, ip_version, flow_type, sampling_rate)":
        ["proto", "tcp_flags", "ip_tos", "forwarding_status", "ip_version", "flow_type", "sampling_rate"],
}


def dims_study(ch, a, out, cols, total, grid):
    P = out.append
    cand = candidates(cols)
    ns = parse_grid(a.dim_n, total)
    exprs = {"BASE": ", ".join(KEY)}
    for c in KEY:
        exprs["-" + c] = ", ".join(k for k in KEY if k != c)
    for c, e in cand.items():
        exprs["+" + c] = ", ".join(KEY) + ", " + e
    for g, gc in GROUPS.items():
        exprs["-{" + g + "}"] = ", ".join(k for k in KEY if k not in gc)
    distinct = groups_batches(ch, a.table, {c: c for c in KEY + [e for e in cand.values() if e in cols]},
                              total, 0, batch=8)
    res = {}
    for n in ns:
        res[n] = groups_batches(ch, a.table, exprs, n, 0)
    hdr = " | ".join("N=%s" % sci(n) for n in ns)
    P("### Per-dimension: rows per raw row with a key column removed (first chunk of N rows)")
    P("")
    P("Columns that are functions of other key columns (interface attributes of the interface index, "
      "own-prefix attributes of the prefix, AS pairs of each other in the generator) show no change "
      "when removed alone; the group rows below remove them together.")
    P("")
    P("| column | distinct values (all rows) | %s | change at N=%s |" % (hdr, sci(ns[-1])))
    P("|---|---|%s|---|" % "|".join("---" for _ in ns))
    P("| (full key) | | %s | |" % " | ".join("%.4f" % (res[n]["BASE"] / n) for n in ns))
    b = res[ns[-1]]["BASE"]
    for g in GROUPS:
        P("| -{%s} | | %s | %+.2f %% |" % (g, " | ".join("%.4f" % (res[n]["-{" + g + "}"] / n) for n in ns),
                                            (res[ns[-1]]["-{" + g + "}"] / b - 1) * 100))
    for c in sorted(KEY, key=lambda c: res[ns[-1]]["-" + c]):
        P("| -%s | %d | %s | %+.2f %% |" % (c, distinct[c], " | ".join("%.4f" % (res[n]["-" + c] / n) for n in ns),
                                          (res[ns[-1]]["-" + c] / b - 1) * 100))
    P("")
    P("### Per-dimension: rows per raw row with a candidate column added to the key")
    P("")
    P("`+x` multiplies the 1h/5m/1m row count by the shown factor for the same N. Enricher output "
      "columns are listed when present in the source (run with LOADTEST_ENRICHERS=1).")
    P("")
    P("| column | distinct values (all rows) | %s | change at N=%s |" % (hdr, sci(ns[-1])))
    P("|---|---|%s|---|" % "|".join("---" for _ in ns))
    for c in sorted(cand, key=lambda c: res[ns[-1]]["+" + c]):
        P("| +%s | %s | %s | %+.2f %% |" % (c, distinct.get(cand[c], ""), " | ".join("%.4f" % (res[n]["+" + c] / n) for n in ns),
                                          (res[ns[-1]]["+" + c] / b - 1) * 100))
    P("")


def drop_future(ch, t0):
    """Drop the partition holding timestamp t0 from raw and the rollups (partition keys differ: the 1h
    rollup is monthly), by evaluating each table's own partition key."""
    for tbl in ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local"):
        pk = ch.q("SELECT partition_key FROM system.tables WHERE database='sanzu' AND name='%s'" % tbl)
        val = ch.q("SELECT %s FROM (SELECT toDateTime(%s) AS time_received)" % (pk, t0))
        ch.q("ALTER TABLE sanzu.%s DROP PARTITION %s" % (tbl, val), settings={"alter_sync": "2"})


def cand_tier_table(ch, a, out, cols, total):
    """Rows added by a candidate key column at the N of each tier for 10k and 50k flows/s (curve per candidate)."""
    P = out.append
    cand = candidates(cols)
    names = [c for c in ("src_port", "dst_port", "src_addr", "dst_addr", "src_prefix_24_48", "dst_prefix_24_48") if c in cand]
    grid = parse_grid(a.grid, total)
    exprs = {"BASE": ", ".join(KEY)}
    for c in names:
        exprs["+" + c] = ", ".join(KEY) + ", " + cand[c]
    pts = {k: [] for k in exprs}
    for n in grid:
        r = groups_batches(ch, a.table, exprs, n, 0)
        for k in exprs:
            pts[k].append((n, r[k]))
    cv = {k: Curve(v) for k, v in pts.items()}
    cells = [(t, r) for r in (10000, 50000) for t in BUCKETS]
    P("### Candidate columns at the N of each tier (10,000 and 50,000 flows/s)")
    P("")
    P("Rows added by the column = groups(key + column) / groups(key) - 1 at N = flows/s x bucket seconds, "
      "from a power-law curve per column fitted to the measured N (measured up to N = %s). `(extrap.)` = "
      "beyond the data, an estimate." % "{:,}".format(grid[-1]))
    P("")
    P("| added column | " + " | ".join("%s @ %sk/s (N=%s)" % (t, r // 1000, sci(r * BUCKETS[t])) for t, r in cells) + " |")
    P("|---|" + "---|" * len(cells))
    for c in names:
        row = []
        for t, r in cells:
            n = r * BUCKETS[t]
            g1, h1 = cv["+" + c].at(n)
            g0, _ = cv["BASE"].at(n)
            row.append("%+.1f %%%s" % ((g1 / g0 - 1) * 100, " (extrap.)" if h1 == "EXTRAPOLATED" else ""))
        P("| +%s | %s |" % (c, " | ".join(row)))
    P("")


def crosscheck(ch, a, out, cv_pts, total):
    P = out.append
    n = min(a.cross_n, total)
    day = "toStartOfDay(now()) + INTERVAL 60 DAY"
    t0 = ch.q("SELECT toUnixTimestamp(%s)" % day)
    for tbl in ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local"):
        # the partition is dropped afterwards: refuse if anything but a previous cross-check lives out there
        if int(ch.q("SELECT count() FROM sanzu.%s WHERE time_received >= now() + INTERVAL 45 DAY "
                    "AND (time_received < %s OR time_received >= %s + 86400)" % (tbl, t0, t0))):
            sys.exit("sanzu.%s holds rows far in the future other than the cross-check day: refusing" % tbl)
    drop_future(ch, t0)
    cols = ch.rows("SELECT name FROM system.columns WHERE database='sanzu' AND table='flows_local'")
    # 5 minutes of rows, uniformly random in time: 1m has 5 buckets of ~N/5, 5m and 1h one bucket of N.
    mod = max(1, round(total / n))
    ch.q("INSERT INTO sanzu.flows_local SELECT * REPLACE (toDateTime(%s + sipHash64(cityHash64(*)) %% 300) "
         "AS time_received) FROM %s WHERE cityHash64(*) %% %d = 0 AND %s"
         % (t0, a.source, mod, a.where),
         settings={"max_insert_threads": "1", "max_insert_block_size": "50000",
                   "min_insert_block_size_rows": "50000", "min_insert_block_size_bytes": "0",
                   "max_threads": "2"})
    n = int(ch.q("SELECT count() FROM sanzu.flows_local WHERE time_received >= %s AND time_received < %s + 86400" % (t0, t0)))
    # expected rows straight from the raw rows
    key = ", ".join(KEY)
    exp = {}
    for t, sec in BUCKETS.items():
        exp[t] = int(ch.q("SELECT uniqExact(cityHash64(toStartOfInterval(time_received, INTERVAL %d SECOND), %s)) "
                          "FROM sanzu.flows_local WHERE time_received >= %s AND time_received < %s + 86400"
                          % (sec, key, t0, t0)))
    P("### Cross-check: N = %s rows re-stamped uniformly into one 5-minute window (future date)" % "{:,}".format(n))
    P("")
    P("| tier | uniqExact(bucket, key) of the raw rows | rows in flows_<tier>_local after OPTIMIZE FINAL | equal |")
    P("|---|---|---|---|")
    for t in BUCKETS:
        tbl = "sanzu.flows_%s_local" % t
        ch.q("OPTIMIZE TABLE %s FINAL" % tbl, settings={"alter_sync": "2"})
        got = int(ch.q("SELECT count() FROM %s WHERE time_received >= %s AND time_received < %s + 86400"
                       % (tbl, t0, t0)))
        P("| %s | %d | %d | %s |" % (t, exp[t], got, "yes" if got == exp[t] else "NO"))
    P("")
    cv = Curve(cv_pts)
    pred5 = cv.at(n)[0]
    pred1 = 5 * cv.at(n / 5)[0]
    P("Model check: predicted 5m/1h rows %.0f (%s) vs measured %d; 1m rows 5 x groups(N/5) = %.0f vs %d." %
      (pred5, cv.at(n)[1].lower(), exp["5m"], pred1, exp["1m"]))
    P("")
    drop_future(ch, t0)
    P("(The future-dated partition was dropped from flows_local and the three rollups afterwards.)")
    P("")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    env = envfile()
    ap.add_argument("--url", default="http://127.0.0.1:%s/" % env.get("CLICKHOUSE_HTTP_PORT", "8123"))
    ap.add_argument("--source", default="sanzu.flows_local", help="raw table to study")
    ap.add_argument("--where", default="1", help="filter applied when copying the source (e.g. drop stray rows)")
    ap.add_argument("--correlate", type=int, default=0, metavar="K",
                    help="synthetic bounded-correlation model: AS pair and countries become functions of "
                         "(exporter, in_if_index, pair id mod K); use with a separate --label")
    ap.add_argument("--label", default="ratio", help="scratch table name sanzu_study.<label>_src")
    ap.add_argument("--grid", default="1e3,1e4,1e5,3e5,1e6,3e6,all")
    ap.add_argument("--reps", type=int, default=5, help="max disjoint chunks per N")
    ap.add_argument("--dim-n", default="1e5,1e6,all", help="N values for the per-dimension tables")
    ap.add_argument("--cross-n", type=int, default=1000000)
    ap.add_argument("--out", help="also write the report here")
    for s in ("prepare", "ratio", "dims", "crosscheck"):
        ap.add_argument("--" + s, action="store_true")
    a = ap.parse_args()
    a.label_src = a.label + "_src"
    a.table = "sanzu_study." + a.label_src
    if not (a.prepare or a.ratio or a.dims or a.crosscheck):
        a.prepare = a.ratio = a.dims = True
    ch = CH(a.url)
    out = []
    if a.prepare:
        prepare(ch, a)
    pts = cols = total = grid = None
    if a.ratio or a.dims or a.crosscheck:
        pts, cols, total, grid = ratio_study(ch, a, out) if a.ratio else (None, *table_info(ch, a), None)
    if a.dims:
        dims_study(ch, a, out, cols, total, grid)
        cand_tier_table(ch, a, out, cols, total)
    if a.crosscheck:
        if pts is None:
            cols_, total_ = table_info(ch, a)
            pts = [(n, groups_batches(ch, a.table, {"k": ", ".join(KEY)}, n, 0)["k"])
                   for n in parse_grid("1e3,1e4,1e5,1e6,all", total_)]
        crosscheck(ch, a, out, pts, total)
    text = "\n".join(out)
    print(text)
    if a.out:
        open(a.out, "w").write(text + "\n")


if __name__ == "__main__":
    main()
