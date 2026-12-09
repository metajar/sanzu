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
  - the reconciliation view (sanzu.rollup_reconcile) does not read the new tables.
Rows are removed afterwards. Quiet on success.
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


def main():
    errs = []
    p, rmse, _, _ = doc_numbers()
    bound = 3 * rmse
    cluster = ch("SELECT getMacro('cluster')")
    tag = random.randrange(0x1000, 0xffff)
    marker = f"TEST-DISTINCT-{int(time.time())}-{os.getpid()}"
    exporter = f"2001:db8:d1:{tag:x}::1"
    h0 = (int(time.time()) // 3600 - 49) * 3600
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
        # reconciliation does not read the sketch tables
        defs = ch("SELECT groupConcat(' ')(create_table_query) FROM system.tables WHERE database = 'sanzu' "
                  "AND name LIKE '%reconcile%'")
        if "flows_distinct" in defs:
            errs.append("a rollup_reconcile object reads flows_distinct_*")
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
                ch(f"ALTER TABLE sanzu.{t} ON CLUSTER '{cluster}' DELETE WHERE exporter_address = toIPv6('{exporter}')")
            except (RuntimeError, OSError):
                pass
    for e in errs:
        print("distinct_sketch: FAIL: " + e, file=sys.stderr)
    if not errs:
        print(f"distinct_sketch: ok (P={p}, bound 3 x {rmse} % = {bound:.2f} %)")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
