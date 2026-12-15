#!/usr/bin/env python3
"""Distinct-address sketch tables on the running stack (`make test-distinct-sketch`, needs `make up`).

Synthetic flows with known distinct src / dst address counts are inserted through sanzu.flows into a
whole hour two days ago, under an exporter address no other test uses. Checks, with the error bound
read from docs/benchmarks/distinct-sketch.md (3 x the measured worst RMSE):
  - every 5m bucket and the 1h bucket: uniqCombined64Merge(P)(src_addrs / dst_addrs) is within the
    bound of uniqExact over the raw rows (and the two 5m buckets merged = the hour, with overlap);
  - the sketch rows exist on BOTH replicas' local tables (the MV fires on the replica that took the
    insert; the replicated target copies the part) and each replica's merge is within the bound;
  - the sketches are keyed by the boundary columns (a second interface pair is a separate row);
  - sanzu.rollup_reconcile_mv does not read the sketch tables; sanzu.distinct_reconcile_mv (0218) does: it
    finds no difference in the hour, and after the sketch rows are deleted from flows_distinct_5m_local
    two checks record the same one and the Prometheus scrape query, as sanzu_metrics, counts the hour;
  - the 5m sketch table keeps 30 days and the 1h one 365 on both replicas (migration 0214);
  - the dashboard's time filter on a 1-minute window returns the whole bucket around it, not nothing.
Rows are removed afterwards. Quiet on success.

Upgrade of the 90-day table (by hand, docs/benchmarks/tiered-retention.md): `--upgrade-seed` on a stack
without 0214 stores sketch rows 45 and 5 days old; after the upgrade `--upgrade-verify` checks that the
45-day-old rows are gone, the 5-day-old and all 1h rows are still there, removes them and checks that
this DELETE, a later mutation of both tables, finishes.
"""
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from dashboards_static import SKETCH_5M_DAYS, SKETCH_FILTER

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOC = os.path.join(ROOT, "docs", "benchmarks", "distinct-sketch.md")
N_SRC, N_DST, OVERLAP = 20000, 3000, 10000


def env(name, default):
    path = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
    try:
        for line in open(path):
            if line.startswith(name + "="):
                return line.split("=", 1)[1].strip() or default
    except OSError:
        pass
    return default


URL = f"http://localhost:{env('CLICKHOUSE_HTTP_PORT', '8123')}/"


def ch(sql, body=None, **params):
    params["query" if body is not None else "database"] = sql if body is not None else "sanzu"
    data = body if body is not None else sql.encode()
    url = URL + ("?" + urllib.parse.urlencode(params) if params else "")
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=data), timeout=300) as r:
            return r.read().decode().strip()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{sql[:80]}: {e.read().decode()[:400]}")


def doc_numbers():
    """(precision, worst RMSE %, max %, seeds) from the 'Error string' line of the doc."""
    text = open(DOC).read()
    m = re.search(r"Error string: `estimated; RMSE ([\d.]+) %, max ([\d.]+) % \((\d+) seeds \+ zipf data\)`", text)
    p = re.search(r"Precision: P = (\d+)", text)
    if not m or not p:
        raise RuntimeError(f"{DOC}: no 'Precision: P = N' / 'Error string: `estimated; RMSE x %, max y % (n seeds + zipf data)`' lines")
    return int(p.group(1)), float(m.group(1)), float(m.group(2)), int(m.group(3))


def scrape_sql():
    """The query of the clickhouse-rollup-reconcile job in prometheus/prometheus.yaml (no YAML parser here)."""
    lines = open(os.path.join(ROOT, "prometheus", "prometheus.yaml")).read().splitlines()
    i = next(n for n, l in enumerate(lines) if l.strip() == "- job_name: clickhouse-rollup-reconcile")
    i = next(n for n in range(i, len(lines)) if lines[n].strip() == "- >-") + 1
    indent = len(lines[i]) - len(lines[i].lstrip())
    out = []
    for line in lines[i:]:
        if line.strip() and len(line) - len(line.lstrip()) < indent:
            break
        out.append(line.strip())
    return " ".join(filter(None, out))


def sketch_check(hour):
    """One run of distinct_reconcile_mv on this replica: {rollup: [raw - sketch srcs, dsts, exporters that differ]}."""
    mark = ch("SELECT toUnixTimestamp64Milli(now64(3))")
    ch("SYSTEM REFRESH VIEW sanzu.distinct_reconcile_mv")
    ch("SYSTEM WAIT VIEW sanzu.distinct_reconcile_mv")
    out = ch(f"SELECT `rollup`, argMax(raw_src_addrs - rollup_src_addrs, check_time), "
             f"argMax(raw_dst_addrs - rollup_dst_addrs, check_time), argMax(differing_exporters, check_time), argMax(raw_src_addrs, check_time) "
             f"FROM sanzu.distinct_reconcile WHERE hour = toDateTime({hour}) "
             f"AND check_time >= fromUnixTimestamp64Milli({mark}) GROUP BY `rollup` FORMAT TSV")
    got = {r: [int(s), int(d), int(n)] for r, s, d, n, raw in (line.split("\t") for line in out.splitlines()) if int(raw)}
    if set(got) != {"distinct_5m", "distinct_1h"}:
        first = ch("SELECT max(checks_from) FROM sanzu.distinct_reconcile")
        raise RuntimeError(f"distinct_reconcile did not check raw rows of hour {hour}: {out!r} (checks_from {first}: "
                           f"1970 only if raw was empty when 0218 ran)")
    return got


def mismatch_hours():
    """{rollup: hours} of this replica from the Prometheus scrape query, as its user."""
    out = ch(scrape_sql(), user="sanzu_metrics", password="sanzu_metrics")
    return dict(re.findall(r'^sanzu_rollup_mismatch_hours\{.*rollup="(\w+)".*\} (\d+)', out, re.M))


UPGRADE_EXPORTER = "2001:db8:d1:214::1"


def upgrade_counts(table):
    """{replica: [rows 45 days old, rows 5 days old]} of the upgrade exporter."""
    cluster = ch("SELECT getMacro('cluster')")
    out = ch(f"SELECT hostName(), countIf(time_received < now() - INTERVAL 40 DAY), "
             f"countIf(time_received >= now() - INTERVAL 40 DAY) FROM clusterAllReplicas('{cluster}', sanzu.{table}) "
             f"WHERE exporter_address = toIPv6('{UPGRADE_EXPORTER}') GROUP BY 1 ORDER BY 1 FORMAT TSV")
    return {h: [int(a), int(b)] for h, a, b in (line.split("\t") for line in out.splitlines())}


def upgrade(seed):
    ttl = ch("SELECT engine_full FROM system.tables WHERE database = 'sanzu' AND name = 'flows_distinct_5m_local'")
    tables = ("flows_distinct_5m_local", "flows_distinct_1h_local")
    if seed:
        if "toIntervalDay(90)" not in ttl:
            raise RuntimeError(f"--upgrade-seed needs a stack without 0214, the TTL is already: {ttl}")
        for t in tables:
            for days in (45, 5):
                ch(f"INSERT INTO sanzu.{t} SELECT toStartOfHour(now() - INTERVAL {days} DAY), "
                   f"toIPv6('{UPGRADE_EXPORTER}'), 1, 2, 'external', 'internal', "
                   f"uniqCombined64State(14)(toIPv6('2001:db8::1')), uniqCombined64State(14)(toIPv6('2001:db8::2'))")
            ch(f"SYSTEM SYNC REPLICA sanzu.{t}")
    elif f"toIntervalDay({SKETCH_5M_DAYS})" not in ttl:
        raise RuntimeError(f"--upgrade-verify: 0214 has not run, the TTL is: {ttl}")
    deadline = time.time() + 120
    while True:
        got = {t: upgrade_counts(t) for t in tables}
        want = {t: [0 if t == tables[0] and not seed else 1, 1] for t in tables}
        if all(len(got[t]) == 2 and all(v == want[t] for v in got[t].values()) for t in tables):
            break
        if time.time() > deadline:
            raise RuntimeError(f"rows [45 days old, 5 days old] per replica: got {got}, want {want} on both")
        time.sleep(2)
    if not seed:
        for t in tables:
            ch(f"ALTER TABLE sanzu.{t} DELETE WHERE exporter_address = toIPv6('{UPGRADE_EXPORTER}')")
        cluster = ch("SELECT getMacro('cluster')")
        deadline = time.time() + 120
        while True:
            left = ch(f"SELECT hostName(), table, mutation_id, parts_to_do_names FROM clusterAllReplicas('{cluster}', "
                      f"system.mutations) WHERE database = 'sanzu' AND table IN {tables} AND NOT is_done FORMAT TSV")
            if not left:
                break
            if time.time() > deadline:
                raise RuntimeError(f"mutations of the sketch tables still unfinished after 120 s:\n{left}")
            time.sleep(2)
    print(f"distinct_sketch: upgrade {'seeded' if seed else 'ok'}: {got}")


def main():
    if sys.argv[1:] in (["--upgrade-seed"], ["--upgrade-verify"]):
        try:
            upgrade(sys.argv[1] == "--upgrade-seed")
        except (RuntimeError, OSError, ValueError) as e:
            print(f"distinct_sketch: FAIL: {e}", file=sys.stderr)
            return 1
        return 0
    if sys.argv[1:]:
        print(__doc__)
        return 0 if sys.argv[1] in ("-h", "--help") else 2
    errs = []
    p, rmse, _, _ = doc_numbers()
    bound = 3 * rmse
    cluster = ch("SELECT getMacro('cluster')")
    tag = random.randrange(0x1000, 0xffff)
    marker = f"TEST-DISTINCT-{int(time.time())}-{os.getpid()}"
    exporter = f"2001:db8:d1:{tag:x}::1"
    other = f"2001:db8:d1:{tag:x}::2"
    # the hour 48 hours before the last closed one, which the reconciliation always checks; its hours move at
    # 10 past, so do not straddle that
    while 420 <= time.time() % 3600 < 605:
        time.sleep(5)
    h0 = ((int(time.time()) - 600) // 3600 - 49) * 3600
    t5 = [h0 + 300 * 3, h0 + 300 * 7]            # two 5m buckets in the hour
    # addresses: bucket 0 srcs 0..N-1, bucket 1 srcs N-OVERLAP..2N-OVERLAP-1 (OVERLAP shared)
    src_range = [(0, N_SRC), (N_SRC - OVERLAP, 2 * N_SRC - OVERLAP)]
    rows = []
    for b, (lo, hi) in enumerate(src_range):
        for i in range(lo, hi):
            t = t5[b] + (i % 290)
            rows.append({"time_received": t, "time_flow_start": t - 5, "time_flow_end": t, "sampling_rate": 1,
                         "flow_type": marker, "exporter_address": exporter, "in_if_index": 1, "out_if_index": 2,
                         "in_if_boundary": "external", "out_if_boundary": "internal",
                         "src_addr": f"2001:db8:{tag:x}:1:{i >> 16:x}:{i & 0xffff:x}::1",
                         "dst_addr": f"2001:db8:{tag:x}:2::{(i + b * 1000) % N_DST:x}",
                         "src_port": 40000, "dst_port": 443, "ip_version": 6, "proto": 6, "bytes": 100, "packets": 1})
    # a second interface pair in bucket 0: 500 addresses, must be its own row
    for i in range(500):
        t = t5[0] + 1
        rows.append({"time_received": t, "time_flow_start": t - 5, "time_flow_end": t, "sampling_rate": 1,
                     "flow_type": marker, "exporter_address": exporter, "in_if_index": 3, "out_if_index": 4,
                     "in_if_boundary": "internal", "out_if_boundary": "external",
                     "src_addr": f"2001:db8:{tag:x}:3::{i:x}", "dst_addr": f"2001:db8:{tag:x}:4::{i:x}",
                     "src_port": 40000, "dst_port": 443, "ip_version": 6, "proto": 6, "bytes": 100, "packets": 1})
    # Edge values raw accepts (the MVs must not throw on any of them, or every MV of the insert aborts):
    # all-zero and IPv4-mapped addresses, zero ports / interfaces, empty strings, zero bytes.
    edge_src = ["::", "::ffff:192.0.2.1", "2001:db8::1", "::1"]
    for i, a in enumerate(edge_src):
        t = t5[1] + 2
        rows.append({"time_received": t, "time_flow_start": t, "time_flow_end": t, "sampling_rate": 0,
                     "flow_type": marker, "exporter_address": exporter, "in_if_index": 0, "out_if_index": 0,
                     "in_if_boundary": "", "out_if_boundary": "", "src_addr": a, "dst_addr": "::",
                     "src_port": 0, "dst_port": 0, "ip_version": 0, "proto": 0, "bytes": 0, "packets": 0,
                     "exporter_name": "", "src_country": "", "dst_country": ""})
    try:
        ch("INSERT INTO sanzu.flows FORMAT JSONEachRow", "\n".join(map(json.dumps, rows)).encode(),
           distributed_foreground_insert=1)
        # Wait for the replicated parts: both replicas have sketch rows for this exporter in both tables.
        want_rows = {"flows_distinct_5m_local": 4, "flows_distinct_1h_local": 2}
        deadline = time.time() + 60
        while True:
            have = {}
            for t in want_rows:
                out = ch(f"SELECT hostName(), count() FROM clusterAllReplicas('{cluster}', sanzu.{t}) "
                         f"WHERE exporter_address = toIPv6('{exporter}') GROUP BY 1 ORDER BY 1 FORMAT TSV")
                have[t] = [tuple(l.split("\t")) for l in out.splitlines()]
            # a part can still be unmerged (count > rows): wait only for presence on both replicas
            if all(len(v) == 2 for v in have.values()) or time.time() > deadline:
                break
            time.sleep(2)
        for t, v in have.items():
            if len(v) != 2:
                errs.append(f"{t}: sketch rows for the test exporter on {len(v)} replica(s) ({v}), want 2")

        def truth(col, lo, hi, extra=""):
            return int(ch(f"SELECT uniqExact({col}) FROM sanzu.flows_local WHERE flow_type = '{marker}' "
                          f"AND time_received >= {lo} AND time_received < {hi} {extra}"))

        def check(label, est, tr):
            err = 100.0 * (est - tr) / tr
            if abs(err) > bound:
                errs.append(f"{label}: sketch {est} vs uniqExact {tr}: {err:+.2f} % exceeds 3 x RMSE = {bound:.2f} %")

        ext = "AND in_if_index = 1"
        for tbl, lo, hi, nm in [("flows_distinct_5m_local", t5[0], t5[0] + 300, "5m bucket 0"),
                                ("flows_distinct_5m_local", t5[1], t5[1] + 300, "5m bucket 1"),
                                ("flows_distinct_1h_local", h0, h0 + 3600, "1h bucket")]:
            for col, sk in (("src_addr", "src_addrs"), ("dst_addr", "dst_addrs")):
                # each replica separately, then the Distributed table (one shard: replicas hold the same rows)
                out = ch(f"SELECT hostName(), uniqCombined64Merge({p})({sk}) FROM clusterAllReplicas('{cluster}', sanzu.{tbl}) "
                         f"WHERE exporter_address = toIPv6('{exporter}') AND in_if_index = 1 "
                         f"AND time_received >= {lo} AND time_received < {hi} GROUP BY 1 ORDER BY 1 FORMAT TSV")
                per = [l.split("\t") for l in out.splitlines()]
                for host, est in per:
                    check(f"{nm} {sk} on {host}", int(est), truth(col, lo, hi, ext))
                dist = tbl.replace("_local", "")
                est = int(ch(f"SELECT uniqCombined64Merge({p})({sk}) FROM sanzu.{dist} WHERE exporter_address = "
                             f"toIPv6('{exporter}') AND in_if_index = 1 AND time_received >= {lo} AND time_received < {hi}"))
                check(f"{nm} {sk} via sanzu.{dist}", est, truth(col, lo, hi, ext))
        # the 5m states merged equal the hour (overlap counted once): 30000 distinct srcs
        est = int(ch(f"SELECT uniqCombined64Merge({p})(src_addrs) FROM sanzu.flows_distinct_5m WHERE exporter_address = "
                     f"toIPv6('{exporter}') AND in_if_index = 1 AND time_received >= {h0} AND time_received < {h0 + 3600}"))
        check("two 5m buckets merged (srcs, overlap once)", est, 2 * N_SRC - OVERLAP)
        # the second interface pair is its own row, not folded into the first
        est = int(ch(f"SELECT uniqCombined64Merge({p})(src_addrs) FROM sanzu.flows_distinct_5m WHERE exporter_address = "
                     f"toIPv6('{exporter}') AND in_if_index = 3 AND in_if_boundary = 'internal'"))
        if est != 500:
            errs.append(f"second interface pair: {est} distinct srcs, want 500 (small sets are exact)")
        est = int(ch(f"SELECT uniqCombined64Merge({p})(src_addrs) FROM sanzu.flows_distinct_5m WHERE exporter_address = "
                     f"toIPv6('{exporter}') AND in_if_index = 0 AND in_if_boundary = ''"))
        if est != len(edge_src):
            errs.append(f"edge rows (::, IPv4-mapped, zero ports, empty strings): {est} distinct srcs, want {len(edge_src)}")
        # retention (0214) on both replicas
        for tbl, days in (("flows_distinct_5m_local", SKETCH_5M_DAYS), ("flows_distinct_1h_local", 365)):
            out = ch(f"SELECT hostName(), position(engine_full, 'TTL time_received + toIntervalDay({days}) ') > 0 "
                     f"FROM clusterAllReplicas('{cluster}', system.tables) WHERE database = 'sanzu' AND name = '{tbl}' "
                     f"ORDER BY 1 FORMAT TSV")
            if [line.split("\t")[1] for line in out.splitlines()] != ["1", "1"]:
                errs.append(f"{tbl}: TTL is not {days} days on both replicas: {out!r}")
        # the dashboard's filter on a 1-minute window inside bucket 0: the whole 5m bucket / the whole hour
        for tbl, res, want in (("flows_distinct_5m", 300, N_SRC), ("flows_distinct_1h", 3600, 2 * N_SRC - OVERLAP)):
            cond = (SKETCH_FILTER.replace("${sketch_res}", str(res))
                    .replace("$__fromTime", f"toDateTime({t5[0] + 60})").replace("$__toTime", f"toDateTime({t5[0] + 120})"))
            est = int(ch(f"SELECT uniqCombined64Merge({p})(src_addrs) FROM sanzu.{tbl} WHERE {cond} "
                         f"AND exporter_address = toIPv6('{exporter}') AND in_if_index = 1"))
            check(f"1-minute window on {tbl}", est, want)
        # the sketches have a reconciliation of their own
        defs = ch("SELECT create_table_query FROM system.tables WHERE database = 'sanzu' AND name = 'rollup_reconcile_mv'")
        if "flows_distinct" in defs:
            errs.append("rollup_reconcile_mv reads flows_distinct_* (distinct_reconcile_mv does that)")
        got = sketch_check(h0)
        if got != {"distinct_5m": [0, 0, 0], "distinct_1h": [0, 0, 0]}:
            errs.append(f"raw - sketch in the test hour, nothing lost: {got}, want 0 everywhere")
        # the 5m sketches under another exporter: the sums over the exporters agree, two exporters differ
        ch(f"INSERT INTO sanzu.flows_distinct_5m_local SELECT * REPLACE (toIPv6('{other}') AS exporter_address) "
           f"FROM (SELECT * FROM sanzu.flows_distinct_5m_local WHERE exporter_address = toIPv6('{exporter}'))")
        ch(f"ALTER TABLE sanzu.flows_distinct_5m_local DELETE WHERE exporter_address = toIPv6('{exporter}') "
           f"SETTINGS mutations_sync = 2")
        got = sketch_check(h0)
        if got != {"distinct_5m": [0, 0, 2], "distinct_1h": [0, 0, 0]}:
            errs.append(f"5m sketches moved to another exporter: {got}, want sums that agree and 2 differing exporters")
        sketch_check(h0)
        if mismatch_hours()["distinct_5m"] == "0":
            errs.append("the scrape query does not count an hour whose differences cancel between two exporters")
        ch(f"ALTER TABLE sanzu.flows_distinct_5m_local DELETE WHERE exporter_address = toIPv6('{other}') "
           f"SETTINGS mutations_sync = 2")
        first, second = sketch_check(h0), sketch_check(h0)
        if first != second or min(first["distinct_5m"]) <= 0 or first["distinct_1h"] != [0, 0, 0]:
            errs.append(f"raw - sketch after deleting 5m sketch rows: {first}, then {second}; want the same twice, "
                        f"distinct_5m above 0, distinct_1h 0")
        hours = mismatch_hours()
        if set(hours) != {"1m", "5m", "1h", "distinct_5m", "distinct_1h"} or hours["distinct_5m"] == "0":
            errs.append(f"the scrape query does not count the mismatched sketch hour: {hours}")
    except (RuntimeError, OSError, ValueError) as e:
        errs.append(str(e))
    finally:
        for t in ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local"):
            try:
                ch(f"ALTER TABLE sanzu.{t} DELETE WHERE exporter_address = toIPv6('{exporter}') SETTINGS mutations_sync = 1")
            except (RuntimeError, OSError):
                pass
        for t in ("flows_distinct_5m_local", "flows_distinct_1h_local"):
            try:
                ch(f"ALTER TABLE sanzu.{t} ON CLUSTER '{cluster}' DELETE WHERE exporter_address IN (toIPv6('{exporter}'), toIPv6('{other}')) "
                   "SETTINGS mutations_sync = 2")
            except (RuntimeError, OSError):
                pass
        try:
            ch("SYSTEM REFRESH VIEW sanzu.distinct_reconcile_mv")  # clears the planted difference
        except (RuntimeError, OSError):
            pass
    for e in errs:
        print("distinct_sketch: FAIL: " + e, file=sys.stderr)
    if not errs:
        print(f"distinct_sketch: ok (P={p}, bound 3 x {rmse} % = {bound:.2f} %)")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
