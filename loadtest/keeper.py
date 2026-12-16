"""Keeper's load between two readings (python3 stdlib, runs on the host). Used by report.py and tests/insert_faults.py:

  a = keeper.read(COMPOSE + ["exec", "-T"], ["clickhouse-01", "clickhouse-02"])
  ...
  b = keeper.read(COMPOSE + ["exec", "-T"], ["clickhouse-01", "clickhouse-02"], last=True)
  print(keeper.text(keeper.between(a, b, inserts=412)))     (inserts: INSERTs between the two, or None)

Two readings, no polling, and nothing here raises: what cannot be read is None, with the reason in "errors".
operations: Keeper's own counters by type, each request inside a Multi or MultiRead counted by itself. One read of a
part list is ONE message and one Get per part, so messages alone hide it. Keeper's counter RequestTotal is not used: in
26.8 it counts each request twice (the counters by type agree with the clients' log). One Keeper is read: in a Keeper
cluster each node counts only the requests of its own clients."""
import json
import os
import re
import subprocess
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
READS, WRITES = ("Get", "List", "Exists"), ("Create", "Remove", "Set")
COUNTERS = {t: "Keeper%sRequest" % t for t in READS + WRITES + ("Check",)}   # Check: a condition inside a Multi
COUNTERS.update(read_messages="KeeperReadBatchTotalRequests", write_messages="KeeperWriteBatchTotalRequests",
                refused_for_memory="KeeperRequestRejectedDueToSoftMemoryLimitCount")
# 127.0.0.1: localhost is ::1 first in the image and Keeper listens on IPv4 only. Field 22 of stat: when the process started
SCRIPT = ("wget -qO- -T 5 http://127.0.0.1:9363/metrics | grep '^ClickHouseProfileEvents_Keeper'; cd /sys/fs/cgroup; "
          "echo start $(cut -d' ' -f22 /proc/1/stat); echo peak $(cat memory.peak); echo limit $(cat memory.max); "
          "grep '^anon ' memory.stat")
CHILDREN = ("SELECT s.zookeeper_path AS path, s.replica_name AS replica, (SELECT numChildren FROM system.zookeeper WHERE path = "
            "(SELECT replica_path FROM system.replicas WHERE database = 'sanzu' AND table = 'flows_local') AND name = 'parts') AS n "
            "FROM system.replicas AS s WHERE database = 'sanzu' AND table = 'flows_local' FORMAT JSONEachRow")
BAD = (OSError, RuntimeError, ValueError, KeyError, IndexError, subprocess.SubprocessError)
TIMEOUT_S = 15


def _run(exec_, service, args):
    r = subprocess.run(list(exec_) + [service] + args, capture_output=True, text=True, timeout=TIMEOUT_S,
                       stdin=subprocess.DEVNULL, cwd=ROOT)
    if r.returncode:
        raise RuntimeError((r.stderr.strip() or "exit %d" % r.returncode)[-200:])
    return r.stdout


def _sql(exec_, server, sql):
    return _run(exec_, server, ["clickhouse-client", "--receive_timeout", "10", "-q", sql])


def parse(out):
    v = {k: x for k, x in (line.split(None, 1) for line in out.splitlines() if len(line.split(None, 1)) == 2)}
    ev = {n: int(float(v["ClickHouseProfileEvents_" + c])) for n, c in COUNTERS.items()}
    return {"counters": ev, "start": v["start"], "mem_peak": int(v["peak"]), "mem_anon": int(v["anon"]),
            "mem_limit": None if v["limit"] == "max" else int(v["limit"])}


def read(exec_, servers, keeper="clickhouse-keeper", last=False):
    """One reading. last=True for the second one: the counters first, so that the questions for the part lists
    stay outside the two readings."""
    out = {"counters": None, "parts": {}, "errors": []}

    def counters():
        try:
            out.update(parse(_run(exec_, keeper, ["sh", "-c", SCRIPT])), wall=time.time())
        except BAD as e:
            out["errors"].append("%s: %s %s" % (keeper, type(e).__name__, e))

    if last:
        counters()
    for s in servers:
        try:
            x = json.loads(_sql(exec_, s, CHILDREN))
            shard = re.search(r"/tables/([^/]+)/", x["path"])
            out["parts"]["%s/%s" % (shard.group(1) if shard else x["path"], x["replica"])] = int(x["n"])
        except BAD as e:
            out["parts"][s] = None
            out["errors"].append("%s: %s %s" % (s, type(e).__name__, e))
    if not last:
        counters()
    return out


def between(a, b, inserts=None):
    """What Keeper did from reading a to reading b. operations is None if one is missing or Keeper was started again."""
    out = {"seconds": None, "inserts": inserts, "operations": None, "parts_start": a["parts"], "parts_end": b["parts"],
           "parts_end_max": max((v for v in b["parts"].values() if v is not None), default=None),
           "mem": {k: b.get("mem_" + k) for k in ("peak", "anon", "limit")}, "errors": a["errors"] + b["errors"]}
    if not a["counters"] or not b["counters"]:
        return out
    if a["start"] != b["start"]:
        out["errors"] = out["errors"] + ["Keeper was started again between the readings: its counters began at 0"]
        return out
    d = {k: b["counters"][k] - a["counters"][k] for k in COUNTERS}
    s = out["seconds"] = round(b["wall"] - a["wall"], 1)
    n = {"reads": sum(d[k] for k in READS), "writes": sum(d[k] for k in WRITES), "checks": d["Check"],
         "read_messages": d["read_messages"], "write_messages": d["write_messages"]}
    out.update(operations=n, by_type=d, refused_for_memory=d["refused_for_memory"], window=[a["wall"], b["wall"]],
               per_s={k: round(v / s, 1) for k, v in n.items()} if s else None,
               per_insert={k: round(v / inserts, 1) for k, v in n.items()} if inserts else None)
    return out


def by_path(exec_, servers, d):
    """The same window from system.aggregated_zookeeper_log of the servers (on by default, whole seconds), by path,
    operation and the code that asked. None if a server cannot answer: a part of the servers would look like less load."""
    if not d["operations"]:
        return None
    sql = ("SELECT replaceRegexpAll(replaceRegexpOne(parent_path, '^/clickhouse/tables/[^/]+/', ''), '/replicas/[^/]+', '/replicas/*') "
           "AS path, toString(operation) AS op, component, sum(count) AS n FROM system.aggregated_zookeeper_log WHERE "
           "event_date >= toDate(toDateTime(%d)) AND event_time >= toDateTime(%d) AND event_time < toDateTime(%d) "
           "AND operation NOT IN ('Multi', 'MultiRead', 'Watch', 'Heartbeat') GROUP BY ALL "
           "SETTINGS output_format_json_quote_64bit_integers = 0 FORMAT JSONEachRow" % ((d["window"][0],) * 2 + (d["window"][1],)))
    tot = {}
    for s in servers:
        try:
            _sql(exec_, s, "SYSTEM FLUSH LOGS")
            for x in map(json.loads, _sql(exec_, s, sql).splitlines()):
                k = (x["path"], x["op"], x["component"])
                tot[k] = tot.get(k, 0) + x["n"]
        except BAD as e:
            d["errors"].append("aggregated_zookeeper_log of %s: %s %s" % (s, type(e).__name__, e))
            return None
    lists = sum(n for (p, op, c), n in tot.items()
                if p.endswith("/flows_local/replicas/*/parts") and op == "Get" and c.startswith("SystemZooKeeper"))
    top = sorted(tot.items(), key=lambda kv: -kv[1])[:10]
    return {"total": sum(tot.values()), "part_list_gets": lists,
            "part_list_gets_per_insert": round(lists / d["inserts"], 1) if d["inserts"] else None,
            "top": [{"path": p, "op": op, "component": c, "n": n} for (p, op, c), n in top]}


def text(d, paths=None):
    """One to three lines."""
    mib = lambda v: "?" if v is None else "%.0f" % (v / 1048576.0)
    n, per = d["operations"], d.get("per_insert")
    if n:
        each = lambda k: "%d (%s/s%s)" % (n[k], "?" if not d["per_s"] else d["per_s"][k], ", %s per INSERT" % per[k] if per else "")
        out = "%s s, %s INSERTs: reads %s, writes %s, checks %s; in messages: reads %s, writes %s" % (
            d["seconds"], "?" if d["inserts"] is None else "%d" % d["inserts"], each("reads"), each("writes"), each("checks"),
            each("read_messages"), each("write_messages"))
        out += "; refused for memory %d" % d["refused_for_memory"]
    else:
        out = "operations n/a"
    out += "\nmemory peak since start %s MiB with page cache, %s MiB at the end without it, limit %s MiB; raw parts listed %s" % (
        mib(d["mem"]["peak"]), mib(d["mem"]["anon"]), mib(d["mem"]["limit"]),
        ", ".join("%s: %s -> %s" % (k, d["parts_start"].get(k, "?"), v) for k, v in sorted(d["parts_end"].items())) or "?")
    if paths:
        out += "\nGets of raw part lists through system.zookeeper: %d of %d operations%s; most: %s" % (
            paths["part_list_gets"], paths["total"],
            "" if paths["part_list_gets_per_insert"] is None else ", %s per INSERT" % paths["part_list_gets_per_insert"],
            "; ".join("%s %s %d" % (x["op"], x["path"], x["n"]) for x in paths["top"][:4]))
    if d["errors"]:
        out += "\nnot read: " + "; ".join(d["errors"])
    return out
