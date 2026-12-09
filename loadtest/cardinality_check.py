#!/usr/bin/env python3
"""After a zipf-mode load test: measured distinct counts vs E[distinct].

Queries ClickHouse `uniqExact` of src_addr, dst_addr, src_port, dst_port and
(src_as, dst_as) over the run's rows (time_received >= since) and compares each
with the expected distinct count for the STORED row count M:

  E[distinct] = sum_k 1 - (1 - p_k)**M

with the Zipf-like rank pmf p_k and the populations of loadtest/data/fleet.json
(written by loadtest/gen_data.py --cardinality zipf; rank -> value is injective,
so the expected number of distinct values is the expected number of distinct
ranks; v4 and v6 are separate populations). Passes when every field is within
+-3 % of its expectation.

Used two ways:
  - loadtest/report.py imports check() after a zipf run: the report gains a
    "cardinality" line and the run fails if any field is off.
  - standalone, after a run kept with LOADTEST_KEEP=1:
      LOADTEST_SINCE=<unix seconds of the run start> \
      python3 loadtest/cardinality_check.py
    (CLICKHOUSE_HTTP_PORT and .env as in report.py; the stack must be up).
"""
import json
import os
import sys
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gen_data  # noqa: E402  (rank_pmf / e_distinct; stdlib only)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOL_PCT = 3.0
FIELDS = ("src_addr", "dst_addr", "src_port", "dst_port", "as_pair")


def load_env():
    env = {}
    p = os.path.join(ROOT, ".env")
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k] = v
    env.update(os.environ)
    return env


def make_ch(env):
    url = "http://127.0.0.1:%s/" % env.get("CLICKHOUSE_HTTP_PORT", "8123")

    def ch(query):
        req = urllib.request.Request(url, data=query.encode(), method="POST")
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.read().decode().strip()

    return ch


def check(fleet, since, ch):
    """Compare the run's distinct counts with E[distinct] for the stored rows.

    fleet: loadtest/data/fleet.json of a zipf run; since: unix seconds (rows of
    this run have time_received >= since, as in report.py); ch: query callable.
    Returns (stored_rows, [(field, observed, expected, pct, ok)], all_ok).
    """
    where = "time_received >= toDateTime(%d)" % since
    out = ch("SELECT count(), uniqExact(src_addr), uniqExact(dst_addr), "
             "uniqExact(src_port), uniqExact(dst_port), uniqExact(src_as, dst_as) "
             "FROM sanzu.flows WHERE " + where + " FORMAT TSV")
    parts = out.split("\t")
    m = int(parts[0])
    obs = dict(zip(FIELDS, (int(x) for x in parts[1:])))
    exp = gen_data.e_distinct_zipf(fleet["zipf"]["fields"],
                                   fleet["zipf"]["family_v4_share"], m)
    rows, all_ok = [], m > 0
    for k in FIELDS:
        e = exp[k]
        pct = 100.0 * obs[k] / e if e else (100.0 if obs[k] == 0 else float("inf"))
        ok = e > 0 and abs(pct - 100.0) <= TOL_PCT
        rows.append((k, obs[k], e, pct, ok))
        all_ok = all_ok and ok
    return m, rows, all_ok


def main():
    env = load_env()
    fleet = json.load(open(os.path.join(ROOT, "loadtest", "data", "fleet.json")))
    if fleet.get("cardinality") != "zipf":
        sys.exit("cardinality_check: loadtest/data/fleet.json is not from a zipf run "
                 "(regenerate with LOADTEST_CARDINALITY=zipf)")
    since = env.get("LOADTEST_SINCE")
    if not since:
        sys.exit("cardinality_check: set LOADTEST_SINCE=<unix seconds of the run start>")
    m, rows, ok = check(fleet, int(float(since)), make_ch(env))
    print("cardinality_check: %d stored rows, uniqExact vs E[distinct] (tolerance +-%.0f%%)"
          % (m, TOL_PCT))
    for k, o, e, pct, field_ok in rows:
        print("  %-14s %8d uniqExact  %10.1f expected   %6.1f%%  %s"
              % (k, o, e, pct, "ok" if field_ok else "OFF"))
    print("cardinality_check: %s" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
