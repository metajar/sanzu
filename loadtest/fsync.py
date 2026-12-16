#!/usr/bin/env python3
"""fsync settings of a load-test run and what INSERTs cost under them (python3 stdlib, runs on the host).

  LOADTEST_FSYNC=0|1|2|3|4 loadtest/fsync.py apply     (loadtest/run.sh does this, before the loader starts)

0: nothing is changed (and no table may have them on). 1: fsync_after_insert=1 and fsync_part_directory=1 on
flows_local and its five view targets. 2: 1 plus min_compressed_bytes_to_fsync_after_fetch=1 (the fetched copy).
3: fsync_after_insert=1 and fsync_part_directory=1 on flows_local ONLY; no view target may have them on.
4: 3 plus min_compressed_bytes_to_fsync_after_fetch=1, on flows_local only.
ALTER ... MODIFY SETTING is not replicated, so it runs on every replica; the values are then read back from every
replica and the run stops (exit 1) if any table differs from what was asked. report.py imports this module: it
reads the settings again before and after the run and reports the sink's INSERTs of the steady window."""
import json
import os
import shlex
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPLICAS = ("clickhouse-01", "clickhouse-02")
TABLES = ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local",
          "flows_distinct_5m_local", "flows_distinct_1h_local")
SETTINGS = ("fsync_after_insert", "fsync_part_directory", "min_compressed_bytes_to_fsync_after_fetch")
OFF = (0, 0, 0)
MODES = {"0": (OFF, OFF), "1": ((1, 1, 0),) * 2, "2": ((1, 1, 1),) * 2, "3": ((1, 1, 0), OFF),
         "4": ((1, 1, 1), OFF)}   # flows_local, each view target
EVENTS = ("FileSync", "FileSyncElapsedMicroseconds", "DirectorySync", "DirectorySyncElapsedMicroseconds")


def mode():
    m = os.environ.get("LOADTEST_FSYNC") or "0"
    if m not in MODES:
        raise RuntimeError("LOADTEST_FSYNC must be 0, 1, 2, 3 or 4 (got %r)" % m)
    return m


def wanted(m, table):
    return dict(zip(SETTINGS, MODES[m][0 if table == "flows_local" else 1]))


def run(replica, sql, user="default"):
    """SQL on one replica (TSV or JSONEachRow text). Raises if the client fails."""
    compose = shlex.split(os.environ.get("LOADTEST_COMPOSE") or
                          "docker compose --env-file .env -f deploy/docker/compose.yaml "
                          "-f loadtest/compose.override.yaml")
    r = subprocess.run(compose + ["exec", "-T", replica, "clickhouse-client", "--user", user, "-q", sql],
                       cwd=ROOT, capture_output=True, text=True, stdin=subprocess.DEVNULL)
    if r.returncode != 0:
        raise RuntimeError("%s: %s" % (replica, r.stderr.strip()[-400:]))
    return r.stdout


def rows(replica, sql):
    return [json.loads(line) for line in run(replica, sql + " FORMAT JSONEachRow").splitlines() if line.strip()]


def read():
    """{replica: {table: {setting: value}}}: the table's own value, else the server's default for Replicated tables."""
    cols = ", ".join("if(extract(engine_full, '%s = (\\\\d+)') != '', extract(engine_full, '%s = (\\\\d+)'), "
                     "(SELECT value FROM system.replicated_merge_tree_settings WHERE name = '%s')) AS %s"
                     % (s, s, s, s) for s in SETTINGS)
    sql = ("SELECT name, %s FROM system.tables WHERE database = 'sanzu' AND name IN (%s)"
           % (cols, ", ".join("'%s'" % t for t in TABLES)))
    return {r: {x["name"]: {s: int(x[s]) for s in SETTINGS} for x in rows(r, sql)} for r in REPLICAS}


def wrong(state, m):
    """What in state is not mode m: a list of texts, empty when every table of every replica is right."""
    bad = []
    for r in REPLICAS:
        for t in TABLES:
            got = state.get(r, {}).get(t)
            if got != wanted(m, t):
                bad.append("%s %s: %s" % (r, t, "missing" if got is None else
                                          " ".join("%s=%d" % kv for kv in got.items())))
    return bad


def apply(m):
    for r in REPLICAS:
        for t in TABLES:
            pairs = ", ".join("%s = %d" % kv for kv in wanted(m, t).items() if kv[1])
            if pairs:
                run(r, "ALTER TABLE sanzu.%s MODIFY SETTING %s" % (t, pairs))
    bad = wrong(read(), m)
    if bad:
        raise RuntimeError("LOADTEST_FSYNC=%s is not in effect: %s" % (m, "; ".join(bad)))


def text(state):
    """The settings in one line: flows_local, then the view targets (all alike once wrong() is empty)."""
    one = state[REPLICAS[0]]
    return "; ".join("%s %s" % (what, " ".join("%s=%d" % kv for kv in one[t].items()))
                     for what, t in (("flows_local", TABLES[0]), ("the five view targets", TABLES[1])))


def view_setting():
    """{replica: value} of parallel_view_processing as sanzu_ingest gets it. Recorded only, never changed."""
    return {r: run(r, "SELECT value FROM system.settings WHERE name = 'parallel_view_processing'", user="sanzu_ingest").strip()
            for r in REPLICAS}


# ------------------------------------------------------------------ the sink's INSERTs of a window
def collect(t0, t1):
    """{replica: {"queries": [...], "parts": [...]}} for [t0, t1] (epoch s); summarise() makes the numbers."""
    ev = ", ".join("ProfileEvents['%s'] AS %s" % (e, e) for e in EVENTS)
    evs = ", ".join("sum(ProfileEvents['%s']) AS %s" % (e, e) for e in EVENTS)
    until = t1 + 60   # an INSERT that runs at the end of the window is logged after it: counted in "running" only
    when = "event_date >= toDate(toDateTime(%d)) AND event_time >= toDateTime(%d) AND event_time <= toDateTime(%d)" % (t0, t0, t1)
    tables = ", ".join("'%s'" % t for t in TABLES)
    out = {}
    for r in REPLICAS:
        run(r, "SYSTEM FLUSH LOGS")
        out[r] = {
            "queries": rows(r, "SELECT toString(type) AS type, toUInt8(is_initial_query) AS initial, query_duration_ms AS ms, "
                               "toUnixTimestamp64Micro(query_start_time_microseconds) / 1e6 AS start, "
                               "toUInt8(event_time <= toDateTime(%d)) AS inside, "
                               "Settings['insert_deduplication_token'] AS token, "
                               "Settings['parallel_view_processing'] AS pvp, %s "
                               "FROM system.query_log WHERE %s AND user = 'sanzu_ingest' AND query_kind = 'Insert' "
                               "AND type != 'QueryStart'" % (t1, ev, when.replace("<= toDateTime(%d)" % t1, "<= toDateTime(%d)" % until))),
            # part_log: which tables sync, and the fetches (DownloadPart), which query_log does not have. Its file
            # count is too low: 1 for a part of 11 files in 26.8, the parallel syncs are only in query_log (66 = 6 x 11)
            "parts": rows(r, "SELECT toString(event_type) AS event, table, count() AS n, sum(rows) AS part_rows, %s "
                             "FROM system.part_log WHERE %s AND database = 'sanzu' AND table IN (%s) AND error = 0 "
                             "AND event_type IN ('NewPart', 'DownloadPart') GROUP BY event, table ORDER BY event, table"
                             % (evs, when, tables)),
            # when each part of one INSERT was written: end and length
            "writes": rows(r, "SELECT query_id, groupArray(tuple(table, toUnixTimestamp64Micro(event_time_microseconds) / 1e3, "
                              "duration_ms)) AS w FROM system.part_log WHERE %s AND database = 'sanzu' AND table IN (%s) "
                              "AND error = 0 AND event_type = 'NewPart' AND query_id != '' GROUP BY query_id" % (when, tables)),
        }
    return out


def pct(vals, p):
    v = sorted(vals)
    return v[min(len(v) - 1, max(0, int(round(p / 100.0 * (len(v) - 1)))))] if v else None


def side_by_side(writes):
    """How far the six part writes of one INSERT overlap, from part_log (INSERTs with exactly one part per table):
    medians of the writes at once at the peak, the share of the summed write time that overlaps (0 %: strictly one after
    another, 83 %: all six together), the longest write, the sum of the six, and first start to last end."""
    peak, over, longest, total, span = [], [], [], [], []
    for x in writes:
        w = x["w"]
        if sorted(t for t, _, _ in w) != sorted(TABLES):
            continue
        iv = sorted((float(end) - float(ms), float(end)) for _, end, ms in w)
        # an end before a start at the same instant: touching writes do not overlap
        now = top = 0
        busy, last = 0.0, iv[0][0]
        for t, d in sorted([(a, 1) for a, _ in iv] + [(b, -1) for _, b in iv]):
            busy += (t - last) if now else 0
            now, last = now + d, t
            top = max(top, now)
        s = sum(b - a for a, b in iv)
        peak.append(top)
        over.append(100.0 * (1 - busy / s) if s else 0.0)
        longest.append(max(b - a for a, b in iv))
        total.append(s)
        span.append(max(b for _, b in iv) - iv[0][0])
    med = lambda v: round(pct(v, 50), 1) if v else None
    return {"inserts": len(span), "other_inserts": len(writes) - len(span), "writes_at_once_max": med(peak),
            "overlap_pct": med(over), "longest_write_ms": med(longest), "sum_of_writes_ms": med(total),
            "first_start_to_last_end_ms": med(span)}


def running(queries, t0, t1):
    """INSERTs running at the same time in [t0, t1]: {"avg", "max"}."""
    edges, busy = [], 0.0
    for q in queries:
        a, b = max(t0, float(q["start"])), min(t1, float(q["start"]) + int(q["ms"]) / 1e3)
        if b > a:
            busy += b - a
            edges += [(a, 1), (b, -1)]
    now = top = 0
    for _, d in sorted(edges):   # at one instant the end of an INSERT (-1) sorts before the start of the next
        now += d
        top = max(top, now)
    return {"avg": round(busy / (t1 - t0), 2) if t1 > t0 else None, "max": top}


def summarise(per_replica, t0, t1):
    """Both replicas together, and the two counts per replica."""
    seen = [q for x in per_replica.values() for q in x["queries"]]
    qs = [q for q in seen if int(q["inside"])]
    parts = [p for x in per_replica.values() for p in x["parts"]]
    first = [q for q in qs if int(q["initial"])]
    ok = [q for q in first if q["type"] == "QueryFinish"]
    ms = [int(q["ms"]) for q in ok]
    # an INSERT sent again has the token of the first attempt (one shard: one token per claim)
    tokens = [q["token"] for q in first if q["token"]]
    n = len(ok)
    raw = sum(int(p["part_rows"]) for p in parts if p["event"] == "NewPart" and p["table"] == "flows_local")

    def per(total, k, digits=2):
        return round(total / k, digits) if k else None

    def part_sums(event):
        sel = [p for p in parts if p["event"] == event]
        k = sum(int(p["n"]) for p in sel)
        return dict({"parts": k}, **{e + "_per_part": per(sum(int(p[e]) for p in sel), k) for e in EVENTS})

    return {
        "n": n, "failed": len(first) - n, "secondary": len(qs) - len(first),
        "sent_again": len(tokens) - len(set(tokens)), "without_token": len(first) - len(tokens),
        "parallel_view_processing_sent": sorted({q["pvp"] for q in first if q["pvp"]}),
        "views": side_by_side([w for x in per_replica.values() for w in x["writes"]]),
        "running": running([q for q in seen if int(q["initial"])], t0, t1),
        "n_by_replica": {r: sum(1 for q in x["queries"] if int(q["initial"]) and int(q["inside"]) and q["type"] == "QueryFinish")
                         for r, x in per_replica.items()},
        "rows_per_insert": per(raw, n, 0),
        "latency_ms": {"p50": pct(ms, 50), "p95": pct(ms, 95), "p99": pct(ms, 99), "max": max(ms) if ms else None},
        "per_insert": {e: per(sum(int(q[e]) for q in ok), n) for e in EVENTS},
        "written_parts": part_sums("NewPart"), "fetched_parts": part_sums("DownloadPart"),
        "file_syncs_by_table": {t: sum(int(p["FileSync"]) for p in parts if p["event"] == "NewPart" and p["table"] == t)
                                for t in TABLES},
    }


# ------------------------------------------------------------------ the disk below Docker
def disk():
    """Device, model, filesystem and free space of Docker's root folder; what cannot be read is None."""
    def out(*a):
        try:
            return subprocess.run(a, capture_output=True, text=True, timeout=20).stdout.strip() or None
        except (OSError, subprocess.SubprocessError):
            return None
    root = out("docker", "info", "-f", "{{.DockerRootDir}}")
    d = {"docker_root": root, "source": None, "fstype": None, "options": None, "free_gb": None, "device": None,
         "model": None, "write_cache": None, "storage_driver": out("docker", "info", "-f", "{{.Driver}}")}
    if not root:
        return d
    for k, col in (("source", "SOURCE"), ("fstype", "FSTYPE"), ("options", "OPTIONS")):
        d[k] = out("findmnt", "-no", col, "-T", root)
    avail = out("findmnt", "-bno", "AVAIL", "-T", root)
    d["free_gb"] = round(int(avail) / 1e9, 1) if avail and avail.isdigit() else None
    # from the partition (or LVM, RAID) down to the disk itself: the last line of the inverse tree
    for line in (out("lsblk", "-snrpo", "NAME,TYPE", d["source"]) or "").splitlines() if d["source"] else []:
        name, _, kind = line.partition(" ")
        if kind == "disk":
            d["device"] = name
    if d["device"]:
        d["model"] = out("lsblk", "-dno", "MODEL", d["device"])
        try:
            d["write_cache"] = open("/sys/block/%s/queue/write_cache" % os.path.basename(d["device"])).read().strip()
        except OSError:
            pass
    return d


def main():
    if sys.argv[1:] not in (["apply"], ["check"]):
        print(__doc__, file=sys.stderr)
        return 2
    try:
        m = mode()
        if sys.argv[1] == "apply":   # check: only the value of LOADTEST_FSYNC, before a stack is started
            apply(m)
    except RuntimeError as e:
        print("loadtest/fsync.py: %s" % e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
