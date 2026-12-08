#!/usr/bin/env python3
"""Provenance audit of sanzu.flows: duplicates and gaps by Kafka (partition, offset).

Every row names the flows-raw record it came from (docs/schema.md "Provenance"), so for the
rows with time_received in [--from, --to):

  duplicates  rows beyond the first of one (partition, offset): a redelivered flow. Exact:
              every copy of a record has the same time_received, so no window edge splits one.
  missing     per partition, offsets between the lowest and highest stored in the window
              that no row has. A row of another time_received still counts as stored (from
              --lookback seconds before --from up to now).
  With Kafka (--docker, or --committed / --dlq-headers) the missing offsets are split into
  dead_lettered (named by a flows-dlq record's sanzu_source), pending (not yet committed by
  Connect) and unexplained, and a window that reaches the newest stored row is extended to
  the committed offset (records acknowledged but not stored).

Limits: offsets missing before the first or after the last stored one of the window are not
seen (overlap consecutive windows by a few minutes), nor is a partition that has no row. Rows without provenance (65535) are
counted and left out.

Exit status: 0 clean, 1 duplicates or unexplained missing offsets, 2 the audit failed.

Usage: clickhouse/audit/provenance.py [--from T] [--to T] [--docker] [--json] ...
Times: unix seconds or RFC3339 (UTC when no zone). Default: the 24 h up to 5 minutes ago.
Connection: CLICKHOUSE_URL (default: the Docker stack's port from ./.env), CLICKHOUSE_USER
(default), CLICKHOUSE_PASSWORD. Python 3 standard library only.
"""
import argparse
import bisect
import datetime
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NO_PARTITION = 65535  # sentinel of migration 0200
BLOCK = 1_000_000     # offsets per block when listing missing ones
SETTLE = 300
# Columns that come from the record itself (not from enrichment data, which may differ
# between two deliveries): rows of one (partition, offset) must agree on them.
RECORD_COLUMNS = ("time_received, time_flow_start, time_flow_end, flow_type, exporter_address, "
                  "in_if_index, out_if_index, src_addr, dst_addr, src_port, dst_port, proto, "
                  "tcp_flags, bytes, packets")


class AuditError(Exception):
    pass


def dotenv(name, default):
    try:
        with open(os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))) as f:
            for line in f:
                if line.startswith(name + "="):
                    return line.split("=", 1)[1].strip() or default
    except OSError:
        pass
    return default


def parse_time(s):
    if re.fullmatch(r"\d+", s):
        return int(s)
    try:
        t = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        raise AuditError(f"cannot read time {s!r} (unix seconds or RFC3339)")
    if t.tzinfo is None:
        t = t.replace(tzinfo=datetime.timezone.utc)
    return int(t.timestamp())


def iso(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class ClickHouse:
    def __init__(self, url, user, password, table):
        self.url, self.table = url.rstrip("/") + "/", table
        self.headers = {"X-ClickHouse-User": user, "X-ClickHouse-Key": password}
        self.read_rows = 0
        self.peak_memory = 0

    def rows(self, sql):
        params = urllib.parse.urlencode({
            "default_format": "JSONCompactEachRow",
            "output_format_json_quote_64bit_integers": 0,
            # spill instead of failing when listing many duplicated pairs
            "max_bytes_before_external_group_by": 500_000_000,
            "wait_end_of_query": 1,
        })
        req = urllib.request.Request(self.url + "?" + params, data=sql.encode(), headers=self.headers)
        try:
            with urllib.request.urlopen(req, timeout=3600) as r:
                body = r.read().decode()
                summary = json.loads(r.headers.get("X-ClickHouse-Summary") or "{}")
        except urllib.error.HTTPError as e:
            raise AuditError(f"ClickHouse: {e.read().decode(errors='replace')[:600]}")
        except OSError as e:
            raise AuditError(f"cannot reach ClickHouse at {self.url}: {e}")
        self.read_rows += int(summary.get("read_rows", 0))
        self.peak_memory = max(self.peak_memory, int(summary.get("memory_usage", 0)))
        return [json.loads(line) for line in body.splitlines() if line]


def in_window(a, b):
    return (f"time_received >= toDateTime({a}) AND time_received < toDateTime({b}) "
            f"AND kafka_partition != {NO_PARTITION}")


def duplicates(ch, t_from, t_to, chunk, examples):
    """Exact, in time chunks to bound memory: copies of a record share time_received."""
    per_partition, found, chunk_distinct = {}, [], {}
    a = t_from
    while a < t_to:
        b = min(a + chunk, t_to)
        affected = []
        for p, rows, distinct in ch.rows(
                f"SELECT kafka_partition, count(), groupBitmap(kafka_offset) FROM {ch.table} "
                f"WHERE {in_window(a, b)} GROUP BY kafka_partition"):
            chunk_distinct[p] = chunk_distinct.get(p, 0) + distinct
            if rows > distinct:
                affected.append(str(p))
        if affected:
            pairs = (f"SELECT kafka_partition AS p, kafka_offset AS o, count() AS c, "
                     f"uniqExact(cityHash64({RECORD_COLUMNS})) AS variants, min(time_received) AS t "
                     f"FROM {ch.table} WHERE {in_window(a, b)} AND kafka_partition IN ({','.join(affected)}) "
                     f"GROUP BY p, o HAVING c > 1")
            for p, n_pairs, extra, conflicting in ch.rows(
                    f"SELECT p, count(), sum(c - 1), countIf(variants > 1) FROM ({pairs}) GROUP BY p"):
                d = per_partition.setdefault(p, {"pairs": 0, "extra_rows": 0, "conflicting_pairs": 0})
                d["pairs"] += n_pairs
                d["extra_rows"] += extra
                d["conflicting_pairs"] += conflicting
            if len(found) < examples:
                for p, o, c, variants, t in ch.rows(
                        f"SELECT p, o, c, variants, toUnixTimestamp(t) FROM ({pairs}) "
                        f"ORDER BY p, o LIMIT {examples - len(found)}"):
                    found.append({"partition": p, "offset": o, "rows": c,
                                  "same_record": variants == 1, "time_received": iso(t)})
        a = b
    return per_partition, found, chunk_distinct


def missing_ranges(ch, since, spans):
    """{partition: [(lo, hi)]} -> {partition: missing offsets in [lo, hi] as [first, last]}.

    One scan counts the stored offsets of every span per block of BLOCK; only blocks with
    a hole are then read offset by offset."""
    if not spans:
        return {}
    base = f"FROM {ch.table} WHERE time_received >= toDateTime({since}) AND "
    cond = " OR ".join(f"(kafka_partition = {p} AND kafka_offset BETWEEN {lo} AND {hi})"
                       for p, (lo, hi) in spans.items())
    have = {(p, b): n for p, b, n in ch.rows(
        f"SELECT kafka_partition, intDiv(kafka_offset, {BLOCK}), groupBitmap(kafka_offset) "
        f"{base}({cond}) GROUP BY 1, 2")}
    result = {}
    for p, (lo, hi) in spans.items():
        out = result[p] = []

        def add(a, b):
            if out and out[-1][1] + 1 == a:
                out[-1][1] = b
            else:
                out.append([a, b])

        for i in range(lo // BLOCK, hi // BLOCK + 1):
            a, b = max(lo, i * BLOCK), min(hi, (i + 1) * BLOCK - 1)
            n = have.get((p, i), 0)
            if n == b - a + 1:
                continue
            if n == 0:
                add(a, b)
                continue
            expect = a
            for (o,) in ch.rows(f"SELECT DISTINCT kafka_offset {base}kafka_partition = {p} "
                                f"AND kafka_offset BETWEEN {a} AND {b} ORDER BY kafka_offset"):
                if o > expect:
                    add(expect, o - 1)
                expect = o + 1
            if expect <= b:
                add(expect, b)
    return result


def without(ranges, offsets_sorted):
    """ranges minus the given offsets."""
    out = []
    for a, b in ranges:
        for o in offsets_sorted[bisect.bisect_left(offsets_sorted, a):bisect.bisect_right(offsets_sorted, b)]:
            if o > a:
                out.append([a, o - 1])
            a = o + 1
        if a <= b:
            out.append([a, b])
    return out


def size(ranges):
    return sum(b - a + 1 for a, b in ranges)


def gaps(ch, t_from, t_to, lookback, committed, dlq, examples, chunk_distinct):
    since = max(t_from - lookback, 0)
    window = {p: (lo, hi, distinct) for p, lo, hi, distinct in ch.rows(
        f"SELECT kafka_partition, min(kafka_offset), max(kafka_offset), groupBitmap(kafka_offset) "
        f"FROM {ch.table} WHERE {in_window(t_from, t_to)} GROUP BY kafka_partition")}
    # newest stored offset per partition, and whether it belongs to the window or earlier
    newest = {}
    if committed is not None:
        newest = {p: (o, t) for p, o, t in ch.rows(
            f"SELECT kafka_partition, max(kafka_offset), toUnixTimestamp(argMax(time_received, kafka_offset)) "
            f"FROM {ch.table} WHERE time_received >= toDateTime({since}) "
            f"AND kafka_partition != {NO_PARTITION} GROUP BY kafka_partition")}
    result, reused = {}, 0
    for p, (lo, hi, distinct) in window.items():
        # one (partition, offset) in two time chunks: two different records share it
        reused += max(chunk_distinct.get(p, 0) - distinct, 0)
        result[p] = {"first": lo, "last": hi}
    for p, (o, t) in newest.items():
        # acknowledged records after the newest stored one belong to a window that reaches it
        reaches = (p in window and window[p][1] >= o) or (p not in window and t < t_from)
        if reaches and committed.get(p, 0) - 1 > o:
            result.setdefault(p, {"first": o + 1, "last": o})
            result[p]["last"] = committed[p] - 1
    # a partition whose window holds every offset of its span needs no second look
    holes = {p: (r["first"], r["last"]) for p, r in result.items()
             if p not in window or window[p][2] != r["last"] - r["first"] + 1}
    found = missing_ranges(ch, since, holes)
    for p, r in sorted(result.items()):
        lo, hi = r["first"], r["last"]
        ranges = found.get(p, [])
        r["missing"] = size(ranges)
        r["expected"], r["stored"] = hi - lo + 1, hi - lo + 1 - r["missing"]
        pending = []
        # no committed offset known for the partition: nothing may be excused as pending
        if committed is not None and p in committed:
            c = committed[p]
            pending = [[max(a, c), b] for a, b in ranges if b >= c]
            ranges = [[a, min(b, c - 1)] for a, b in ranges if a < c]
        unexplained = without(ranges, dlq.get(p, [])) if dlq else ranges
        r["pending"] = size(pending)
        r["dead_lettered"] = None if dlq is None else size(ranges) - size(unexplained)
        r["unexplained"] = size(unexplained)
        r["examples"] = unexplained[:examples]  # unexplained offsets only
    return result, reused


def compose(*args):
    cmd = ["docker", "compose"]
    env_file = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
    if os.path.exists(env_file):
        cmd += ["--env-file", env_file]
    return cmd + ["-f", os.path.join(ROOT, "deploy", "docker", "compose.yaml"), *args]


def run(cmd, what):
    r = subprocess.run(cmd, capture_output=True, timeout=900)
    if r.returncode != 0:
        raise AuditError(f"{what} failed: {r.stderr.decode(errors='replace')[-400:]}")
    return r.stdout.decode(errors="replace")


def docker_committed(group, topic):
    out = run(compose("exec", "-T", "kafka", "sh", "-c",
                      "KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-consumer-groups.sh "
                      f"--bootstrap-server kafka:9092 --describe --group {group}"),
              "reading committed offsets")
    committed = {}
    for f in (line.split() for line in out.splitlines()):
        if len(f) > 3 and f[1] == topic and f[2].isdigit() and f[3].isdigit():
            committed[int(f[2])] = int(f[3])
    if not committed:
        raise AuditError(f"consumer group {group} has no committed offsets on {topic}")
    return committed


def docker_dlq_headers(topic):
    net = dotenv("COMPOSE_PROJECT_NAME", "docker") + "_default"
    return run(["docker", "run", "--rm", "--network", net, "edenhill/kcat:1.7.1", "-b", "kafka:9092",
                "-t", topic, "-C", "-o", "beginning", "-e", "-q", "-f", "%h\n"], f"reading {topic}")


def parse_dlq(text, topic):
    found = {}
    for p, o in re.findall(rf"sanzu_source={re.escape(topic)}:(\d+):(\d+)", text):
        found.setdefault(int(p), set()).add(int(o))
    return {p: sorted(s) for p, s in found.items()}


def audit(args):
    now = int(time.time())
    t_to = parse_time(args.to) if args.to else now - SETTLE
    t_from = parse_time(args.from_) if args.from_ else t_to - 86400
    if t_from >= t_to:
        raise AuditError("--from must be before --to")
    url = os.environ.get("CLICKHOUSE_URL") or f"http://localhost:{dotenv('CLICKHOUSE_HTTP_PORT', '8123')}"
    ch = ClickHouse(url, os.environ.get("CLICKHOUSE_USER", "default"),
                    os.environ.get("CLICKHOUSE_PASSWORD", ""), args.table)
    # Order matters: committed first (everything below it was stored or dead-lettered by
    # then), the DLQ and ClickHouse after.
    committed = dlq_text = None
    if args.committed:
        with open(args.committed) as f:
            committed = {int(a): int(b) for a, b in (line.split() for line in f if line.strip())}
    elif args.docker:
        committed = docker_committed(args.group, args.topic)
    if args.dlq_headers:
        with open(args.dlq_headers, errors="replace") as f:
            dlq_text = f.read()
    elif args.docker:
        dlq_text = docker_dlq_headers(args.dlq_topic)
    dlq = None if dlq_text is None else parse_dlq(dlq_text, args.topic)

    started = time.time()
    rows, without = ch.rows(
        f"SELECT countIf(kafka_partition != {NO_PARTITION}), countIf(kafka_partition = {NO_PARTITION}) "
        f"FROM {ch.table} WHERE time_received >= toDateTime({t_from}) "
        f"AND time_received < toDateTime({t_to})")[0]
    dup, dup_examples, chunk_distinct = duplicates(ch, t_from, t_to, args.chunk, args.examples)
    gap, reused = gaps(ch, t_from, t_to, args.lookback, committed, dlq, args.examples, chunk_distinct)
    totals = {
        "duplicate_rows": sum(d["extra_rows"] for d in dup.values()),
        "duplicate_pairs": sum(d["pairs"] for d in dup.values()),
        "conflicting_pairs": sum(d["conflicting_pairs"] for d in dup.values()),
        "reused_offsets": reused,
        "missing": sum(g["missing"] for g in gap.values()),
        "dead_lettered": None if dlq is None else sum(g["dead_lettered"] for g in gap.values()),
        "pending": sum(g["pending"] for g in gap.values()),
        "unexplained": sum(g["unexplained"] for g in gap.values()),
    }
    return {
        "from": iso(t_from), "to": iso(t_to), "rows": rows, "rows_without_provenance": without,
        "totals": totals,
        "duplicates": {str(p): d for p, d in sorted(dup.items())},
        "duplicate_examples": dup_examples,
        "partitions": {str(p): g for p, g in sorted(gap.items())},
        "kafka": {"committed": committed is not None, "dlq": dlq is not None},
        "cost": {"seconds": round(time.time() - started, 2), "read_rows": ch.read_rows,
                 "peak_query_memory_bytes": ch.peak_memory},
    }


def report(r):
    t = r["totals"]
    print(f"provenance audit {r['from']} .. {r['to']}: {r['rows']} rows with provenance, "
          f"{r['rows_without_provenance']} without (not audited)")
    if r["duplicates"]:
        print("duplicates per partition:")
        for p, d in r["duplicates"].items():
            print(f"  partition {p}: {d['extra_rows']} extra rows over {d['pairs']} offsets")
        for e in r["duplicate_examples"]:
            kind = "" if e["same_record"] else "  <- DIFFERENT FLOWS share this offset"
            print(f"    {e['partition']}:{e['offset']} x{e['rows']} at {e['time_received']}{kind}")
    bad = {p: g for p, g in r["partitions"].items() if g["missing"]}
    if bad:
        print("missing offsets per partition:")
        for p, g in bad.items():
            dead = "unknown" if g["dead_lettered"] is None else g["dead_lettered"]
            print(f"  partition {p}: {g['missing']} of {g['first']}..{g['last']} "
                  f"(dead_lettered {dead}, pending {g['pending']}, unexplained {g['unexplained']})")
            if g["examples"]:
                print("    " + ", ".join(str(a) if a == b else f"{a}-{b}" for a, b in g["examples"]))
    if t["conflicting_pairs"] or t["reused_offsets"]:
        print("WARNING: different flows share a (partition, offset): was flows-raw recreated, or do "
              "two Kafka clusters feed this table? Duplicate and gap counts are not reliable.")
    if r["rows_without_provenance"] and t["missing"]:
        print("note: rows without provenance exist in the window (upgrade, hand inserts); their "
              "records show as missing.")
    if not r["kafka"]["dlq"] and t["missing"]:
        print("note: flows-dlq not read: dead-lettered records count as unexplained (--docker or "
              "--dlq-headers).")
    print("result: " + " ".join(f"{k}={'unknown' if v is None else v}" for k, v in t.items()))
    c = r["cost"]
    print(f"cost: {c['seconds']} s, {c['read_rows']} rows read, peak query memory "
          f"{c['peak_query_memory_bytes'] / 1e6:.0f} MB")


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--from", dest="from_", help="start of the window (default: --to minus 24 h)")
    ap.add_argument("--to", help="end of the window, exclusive (default: now minus 5 min)")
    ap.add_argument("--lookback", type=int, default=7 * 86400,
                    help="how far before --from a missing offset is searched for (default 7 days)")
    ap.add_argument("--chunk", type=int, default=3600, help="seconds per duplicate query (default 3600)")
    ap.add_argument("--docker", action="store_true",
                    help="read committed offsets and flows-dlq from this worktree's Docker stack")
    ap.add_argument("--committed", help="file of 'partition committed-offset' lines of the consumer group")
    ap.add_argument("--dlq-headers", help="file with the headers of flows-dlq (kcat -f '%%h\\n')")
    ap.add_argument("--group", default="sanzu-connect")
    ap.add_argument("--topic", default="flows-raw")
    ap.add_argument("--dlq-topic", default="flows-dlq")
    ap.add_argument("--table", default="sanzu.flows")
    ap.add_argument("--examples", type=int, default=10, help="duplicates / gap ranges listed")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    try:
        r = audit(args)
    except (AuditError, OSError, ValueError, subprocess.TimeoutExpired) as e:
        print(f"provenance audit: ERROR: {e}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(r, indent=1))
    else:
        report(r)
    t = r["totals"]
    return 1 if t["duplicate_rows"] or t["unexplained"] or t["reused_offsets"] else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
