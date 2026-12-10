#!/usr/bin/env python3
"""Query lanes and dashboard query cache on the running stack (`make test-query-cache`, needs `make up`).

  1. settings: what `grafana` and `grafana_forensics` get, and that their constraints refuse
     raising (or zeroing) the limits and the cache TTL;
  2. staleness bound, the accuracy property: rows are inserted into a scratch table at random
     0.5-3 s intervals while `grafana` counts them every 0.5 s for --duration seconds (>= 3 x
     TTL). Every answer must hold at least the rows whose insert had completed TTL + 1 s before
     the query started, and at most the rows whose insert had started before it ended. The cache
     must have been hit and at least one answer must have been stale, or the test proves nothing.
     The same for a rollup-shaped query (with now()) on a Distributed table;
  3. a traffic-overview panel through Grafana /api/ds/query twice: the second run is a cache hit
     (system.query_log); a query through the forensics datasource runs as grafana_forensics;
  4. forensics limits stop a query with their own error, a large GROUP BY spills to disk, and a
     system-table query as `grafana` (cache on) does not fail.

The scratch tables (sanzu.qc_probe_<random>, a new name per run so that no result cached by an
earlier run can answer) are dropped at the end. Prints a summary of what was measured; exits 1
with the problems. Ports come from .env (ENV_FILE).
"""
import argparse
import http.client
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dashboards as live  # noqa: E402  (ports, Grafana HTTP, variable substitution)

GRAFANA_USER = ("grafana", "grafana")
FORENSICS = ("grafana_forensics", "grafana_forensics")
DEFAULT = ("default", "")
TTL = 60
SLACK = 1.0

errs = []
summary = {}


def ch(sql, user=DEFAULT, query_id=None, timeout=900, **settings):
    """Run SQL over HTTP on clickhouse-01. Returns (ok, text)."""
    params = dict(settings)
    if query_id:
        params["query_id"] = query_id
    url = live.CLICKHOUSE + ("?" + urllib.parse.urlencode(params) if params else "")
    req = urllib.request.Request(url, data=sql.encode(),
                                 headers={"X-ClickHouse-User": user[0], "X-ClickHouse-Key": user[1]})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return True, r.read().decode().strip()
    except urllib.error.HTTPError as e:
        return False, e.read().decode().strip()
    except http.client.IncompleteRead as e:
        # An error after the response has started: its text ends a body that is then cut off.
        return False, e.partial.decode(errors="replace").strip()


def must(sql, user=DEFAULT, **kw):
    ok, out = ch(sql, user, **kw)
    if not ok:
        raise RuntimeError(f"{user[0]}: {sql[:100]}: {out[:500]}")
    return out


def log_rows(where, columns, want=1):
    """Rows of system.query_log (finished or failed queries) on clickhouse-01, as JSON. A client can
    have its answer before the server has queued the finish row, so flush and read again until
    `want` rows are there, for up to 20 s."""
    deadline = time.monotonic() + 20
    while True:
        must("SYSTEM FLUSH LOGS")
        out = must(f"SELECT {columns} FROM system.query_log WHERE type != 'QueryStart' AND event_date >= yesterday() "
                   f"AND {where} ORDER BY event_time_microseconds FORMAT JSONEachRow")
        rows = [json.loads(line) for line in out.splitlines()]
        if len(rows) >= want or time.monotonic() > deadline:
            return rows
        time.sleep(0.5)


# --- 1. settings and constraints -----------------------------------------------------------

SEEN = {
    GRAFANA_USER: {
        "readonly": "2", "max_execution_time": "120", "max_memory_usage": "1000000000", "priority": "1",
        "use_query_cache": "1", "query_cache_ttl": "60", "query_cache_nondeterministic_function_handling": "save",
        "query_cache_system_table_handling": "ignore", "query_cache_share_between_users": "0",
    },
    FORENSICS: {
        "readonly": "2", "max_execution_time": "600", "max_memory_usage": "800000000",
        "max_memory_usage_for_user": "1200000000",
        "max_bytes_before_external_group_by": "400000000", "max_bytes_before_external_sort": "400000000",
        "max_threads": "4", "priority": "10", "max_concurrent_queries_for_user": "4", "use_query_cache": "0",
    },
}
REFUSED = {
    GRAFANA_USER: ["max_execution_time = 121", "max_execution_time = 0", "max_memory_usage = 1000000001",
                   "max_memory_usage = 0", "query_cache_ttl = 61", "query_cache_share_between_users = 1",
                   "readonly = 0"],
    FORENSICS: ["max_execution_time = 601", "max_execution_time = 0", "max_memory_usage = 800000001",
                "max_memory_usage = 0", "max_memory_usage_for_user = 1200000001",
                "max_memory_usage_for_user = 0", "max_threads = 5", "max_threads = 0", "priority = 1", "priority = 0",
                "max_concurrent_queries_for_user = 5", "max_concurrent_queries_for_user = 0",
                "query_cache_ttl = 61", "query_cache_share_between_users = 1", "readonly = 0"],
}


def check_settings():
    for user, want in SEEN.items():
        for name, value in want.items():
            got = must(f"SELECT toString(getSetting('{name}'))", user)
            got = {"true": "1", "false": "0"}.get(got, got)
            if got != value:
                errs.append(f"{user[0]}: {name} = {got!r}, want {value!r}")
    for user, changes in REFUSED.items():
        for change in changes:
            ok, out = ch(f"SELECT 1 SETTINGS {change}", user)
            if ok:
                errs.append(f"{user[0]} could set {change}")
            elif "SETTING_CONSTRAINT_VIOLATION" not in out and "READONLY" not in out:
                errs.append(f"{user[0]} {change}: unexpected error: {out[:300]}")


# --- 2. staleness bound --------------------------------------------------------------------

def check_staleness(duration):
    cluster = must("SELECT getMacro('cluster')")
    tag = uuid.uuid4().hex[:8]
    local, dist = f"qc_probe_{tag}_local", f"qc_probe_{tag}"
    t0 = int(time.time()) - 60
    inserts = []  # [started, completed or None], monotonic
    stop = threading.Event()
    writer_error = []

    def writer():
        n = 0
        while not stop.is_set():
            row = [time.monotonic(), None]
            inserts.append(row)
            n += 1
            ok, out = ch(f"INSERT INTO sanzu.{local} VALUES (now(), 1, {n})", async_insert=0)
            if not ok:
                writer_error.append(out[:300])
                return
            row[1] = time.monotonic()
            stop.wait(random.uniform(0.5, 3.0))

    queries = {
        "count": f"SELECT count() FROM sanzu.{local}",
        "rollup on Distributed": "SELECT sum(s) FROM (SELECT toStartOfMinute(t) AS m, sum(v) AS s "
                                 f"FROM sanzu.{dist} WHERE t >= toDateTime({t0}) AND t <= now() + 60 GROUP BY m)",
    }
    samples = {label: [] for label in queries}  # (query_id, started, ended, result)
    thread = threading.Thread(target=writer, daemon=True)
    try:
        must(f"CREATE TABLE sanzu.{local} ON CLUSTER '{cluster}' (t DateTime, v UInt64, n UInt64) "
             f"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{shard}}/sanzu/{local}', '{{replica}}') ORDER BY (t, n)")
        must(f"CREATE TABLE sanzu.{dist} ON CLUSTER '{cluster}' AS sanzu.{local} "
             f"ENGINE = Distributed('{cluster}', sanzu, {local})")
        thread.start()
        end = time.monotonic() + duration
        while time.monotonic() < end and not writer_error:
            for label, sql in queries.items():
                qid = f"qc-{tag}-{uuid.uuid4().hex}"
                started = time.monotonic()
                out = must(sql, GRAFANA_USER, query_id=qid)
                samples[label].append((qid, started, time.monotonic(), int(out or 0)))
            time.sleep(0.5)
    finally:
        stop.set()
        if thread.is_alive():
            thread.join(timeout=60)
        for table in (dist, local):
            ok, out = ch(f"DROP TABLE IF EXISTS sanzu.{table} ON CLUSTER '{cluster}' SYNC")
            if not ok:
                errs.append(f"dropping sanzu.{table}: {out[:300]}")
    if writer_error:
        errs.append(f"insert failed: {writer_error[0]}")

    hits = {r["query_id"]: int(r["hits"]) for r in log_rows(
        f"query_id LIKE 'qc-{tag}-%'", "query_id, ProfileEvents['QueryCacheHits'] AS hits",
        want=sum(len(rows) for rows in samples.values()))}
    for label, rows in samples.items():
        low_bad = high_bad = stale = 0
        max_stale = 0.0
        for qid, started, ended, result in rows:
            must_have = sum(1 for _, done in inserts if done is not None and done <= started - TTL - SLACK)
            may_have = sum(1 for begun, _ in inserts if begun <= ended)
            if result < must_have:
                low_bad += 1
                errs.append(f"{label}: stale beyond the TTL: {result} rows, {must_have} were inserted "
                            f"more than {TTL + SLACK:.0f} s before the query ({qid})")
            if result > may_have:
                high_bad += 1
                errs.append(f"{label}: {result} rows, only {may_have} inserts had started ({qid})")
            done = sorted(d for _, d in inserts if d is not None and d <= started)
            if result < len(done):
                stale += 1
                # age of the oldest completed row the answer does not hold
                max_stale = max(max_stale, started - done[result])
        n_hits = sum(1 for qid, *_ in rows if hits.get(qid, 0) > 0)
        missing = sum(1 for qid, *_ in rows if qid not in hits)
        summary[label] = {"queries": len(rows), "cache_hits": n_hits, "stale_answers": stale,
                          "max_staleness_s": round(max_stale, 2), "ttl_s": TTL, "violations": low_bad + high_bad,
                          "inserts": len(inserts)}
        if missing:
            errs.append(f"{label}: {missing} query ids not in system.query_log")
        if not n_hits:
            errs.append(f"{label}: no QueryCacheHits: the cache was not used, nothing is proven")
        if not stale:
            errs.append(f"{label}: no answer was stale, nothing is proven")


# --- 3. through Grafana --------------------------------------------------------------------

def overview_panel_sql():
    with open(os.path.join(live.DASH_DIR, "traffic-overview.json")) as f:
        d = json.load(f)
    values, filters = {}, {}
    for v in d["templating"]["list"]:
        if v.get("includeAll"):
            filters[v["name"]] = v["allValue"]
        elif v.get("type") in ("custom", "constant", "textbox"):
            values[v["name"]] = live.default_value(v)
    values.update(table="flows", res="60", flow_count_expr="count()")
    panel = next(p for p in live.walk_panels(d["panels"]) if str(p.get("title", "")).startswith("Total traffic"))
    return live.substitute(panel["targets"][0]["rawSql"], values, filters)


def grafana_query(uid, sql, frm, to):
    body = {"from": str(frm * 1000), "to": str(to * 1000), "queries": [{
        "refId": "A", "datasource": {"type": "grafana-clickhouse-datasource", "uid": uid}, "editorType": "sql",
        "rawSql": sql, "format": 1, "queryType": "table", "intervalMs": 60000, "maxDataPoints": 1000}]}
    status, text = live.http(live.GRAFANA + "/api/ds/query", json.dumps(body).encode())
    if status != 200:
        raise RuntimeError(f"Grafana /api/ds/query ({uid}): HTTP {status}: {text[:400]}")


PLUGIN_COLUMNS = ("user, ProfileEvents['QueryCacheHits'] AS hits, ProfileEvents['QueryCacheMisses'] AS misses, "
                  "Settings['max_execution_time'] AS max_execution_time, Settings['use_query_cache'] AS use_query_cache, "
                  "Settings['query_cache_ttl'] AS query_cache_ttl, mapKeys(Settings) AS changed_settings")


def check_grafana_path():
    # A window nobody else asks for, so the first run cannot already be cached.
    to = int(time.time()) - random.randrange(600, 40000)
    frm = to - 3600
    sql = overview_panel_sql()
    where = f"query LIKE '%toDateTime({frm})%' AND query NOT LIKE '%system.query_log%'"
    for _ in range(2):
        grafana_query("clickhouse", sql, frm, to)
    rows = log_rows(where, PLUGIN_COLUMNS, want=2)
    summary["grafana panel"] = rows
    if len(rows) != 2:
        errs.append(f"grafana panel: {len(rows)} queries in query_log, want 2")
    else:
        first, second = rows
        if first["user"] != "grafana" or int(first["hits"]) != 0:
            errs.append(f"grafana panel, first run: want a miss as user grafana, got {first}")
        if int(second["hits"]) != 1:
            errs.append(f"grafana panel, second run: not a cache hit: {second}")

    marker = random.randrange(10**8, 10**9)
    grafana_query("clickhouse-forensics", f"SELECT count() + {marker} FROM sanzu.flows WHERE $__timeFilter(time_received)",
                  frm, to)
    rows = log_rows(f"query LIKE '%+ {marker}%' AND query NOT LIKE '%system.query_log%'", PLUGIN_COLUMNS)
    summary["forensics datasource"] = rows
    if len(rows) != 1 or rows[0]["user"] != "grafana_forensics" or int(rows[0]["hits"]) != 0:
        errs.append(f"forensics datasource: want one uncached query as grafana_forensics, got {rows}")


# --- 4. forensics limits -------------------------------------------------------------------

def expect_error(label, user, sql, code, **settings):
    ok, out = ch(sql, user, **settings)
    if ok:
        errs.append(f"{label}: query succeeded, want {code}")
    elif code not in out:
        errs.append(f"{label}: want {code}, got {out[:300]}")


def check_limits():
    for user in (GRAFANA_USER, FORENSICS):
        ok, out = ch("SELECT count() FROM system.one", user)
        if not ok:
            errs.append(f"{user[0]}: system-table query failed: {out[:300]}")

    # The profile's memory limit itself: an exact set of 200 M numbers needs more than 800 MB
    # and an aggregation without keys cannot spill.
    expect_error("forensics memory limit", FORENSICS,
                 "SELECT uniqExact(number) FROM numbers(200000000)", "MEMORY_LIMIT_EXCEEDED")
    # The time limit's mechanism, lowered per query (waiting 600 s would prove no more).
    expect_error("forensics time limit", FORENSICS, "SELECT sleepEachRow(1) FROM numbers(10)", "TIMEOUT_EXCEEDED",
                 max_execution_time=2, max_block_size=1)

    qid = f"qc-spill-{uuid.uuid4().hex}"
    ok, out = ch("SELECT count() FROM (SELECT number FROM numbers(20000000) GROUP BY number)", FORENSICS,
                 query_id=qid, max_bytes_before_external_group_by=100000000)
    if not ok or out != "20000000":
        errs.append(f"forensics large GROUP BY: {out[:300]}")
    rows = log_rows(f"query_id = '{qid}'",
                    "ProfileEvents['ExternalAggregationWritePart'] AS parts, memory_usage")
    summary["spill"] = rows
    if not rows or int(rows[0]["parts"]) == 0:
        errs.append(f"forensics large GROUP BY did not spill to disk: {rows}")

    # Four running searches fill the lane; the fifth is refused.
    ids = [f"qc-busy-{uuid.uuid4().hex}" for _ in range(4)]
    busy = [threading.Thread(target=ch, daemon=True,
                             args=("SELECT sleepEachRow(1) FROM numbers(60)", FORENSICS, i),
                             kwargs={"max_block_size": 1}) for i in ids]
    in_list = ",".join(f"'{i}'" for i in ids)
    try:
        for t in busy:
            t.start()
        deadline = time.time() + 30
        while must(f"SELECT count() FROM system.processes WHERE query_id IN ({in_list})") != "4":
            if time.time() > deadline:
                errs.append("concurrency limit: four searches did not start")
                return
            time.sleep(0.2)
        expect_error("fifth forensics query", FORENSICS, "SELECT 1", "TOO_MANY_SIMULTANEOUS_QUERIES")
        ok, out = ch("SELECT 1", GRAFANA_USER)
        if not ok:
            errs.append(f"dashboard query while the forensics lane is full: {out[:300]}")
    finally:
        ch(f"KILL QUERY WHERE query_id IN ({in_list}) SYNC")
        for t in busy:
            t.join(timeout=70)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--duration", type=int, default=3 * TTL + 20,
                    help="seconds of the staleness check, at least 3 x TTL (default %(default)s)")
    ap.add_argument("--json", metavar="FILE", help="also write the measurements to FILE")
    args = ap.parse_args()
    if args.duration < 3 * TTL:
        ap.error(f"--duration must be at least {3 * TTL}")

    for step in (check_settings, lambda: check_staleness(args.duration), check_grafana_path, check_limits):
        try:
            step()
        except (RuntimeError, OSError, ValueError, KeyError, StopIteration) as e:
            errs.append(f"{type(e).__name__}: {e}")

    print(json.dumps(summary, indent=1))
    if args.json:
        with open(args.json, "w") as f:
            json.dump({"summary": summary, "problems": errs}, f, indent=1)
            f.write("\n")
    for e in errs:
        print(f"query_cache: FAIL: {e}", file=sys.stderr)
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
