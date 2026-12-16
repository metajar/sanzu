"""What the consumer and the containers did between two points of a run (python3 stdlib, runs on the host). report.py
reads each point once: Kafka's offsets (not Prometheus: that is up to 15 s old), the rows stored, and the host's cgroup
and disk counters, which say what held a container back."""
import os


def group_offsets(out, topic, start):
    """(log end, committed), summed over the partitions of kafka-consumer-groups.sh --describe. A partition without a commit
    ('-') counts from start[partition]. Raises if a partition of start is missing: a part of them would be a smaller lag."""
    end, done = {}, {}
    for f in (line.split() for line in out.splitlines()):
        if len(f) > 4 and f[1] == topic and f[2].isdigit() and f[4].isdigit():
            p = int(f[2])
            end[p], done[p] = int(f[4]), int(f[3]) if f[3].isdigit() else start.get(p, 0)
    missing = sorted(set(start) - set(end))
    if missing or not end:
        raise RuntimeError("kafka-consumer-groups: no line for partitions %s of %s" % (missing, topic))
    return sum(end.values()), sum(done.values())


def cgroup(path):
    """Counters of one container since its start; pressure = microseconds in which some / all of its tasks waited."""
    st = dict(line.split() for line in open(os.path.join(path, "cpu.stat")))
    quota, period = open(os.path.join(path, "cpu.max")).read().split()
    out = {"cpu_s": int(st["usage_usec"]) / 1e6, "periods": int(st.get("nr_periods", 0)), "throttled": int(st.get("nr_throttled", 0)),
           "limit_cores": None if quota == "max" else int(quota) / int(period)}
    for line in open(os.path.join(path, "io.pressure")):
        kind, *kv = line.split()
        out["io_%s_s" % kind] = int(dict(x.split("=") for x in kv)["total"]) / 1e6
    return out


def disk_busy_s(device):
    """Seconds in which the disk had at least one request, since boot; foreign work included."""
    return int(open("/sys/block/%s/stat" % os.path.basename(device)).read().split()[9]) / 1e3


def between(a, b):
    """a, b: {"wall", "rows", "end", "committed", "containers": {name: cgroup()}, "disk_busy_s"}"""
    s = b["wall"] - a["wall"]
    pct = lambda v: round(100.0 * v, 1)
    lag = [x["end"] - x["committed"] for x in (a, b)]
    back = [x["end"] - x["rows"] for x in (a, b)]   # one offset for both points: what was in the topic before the run
    c = {}
    for n, y in sorted(b["containers"].items()):
        x = a["containers"].get(n)
        if not x or y["cpu_s"] < x["cpu_s"]:   # started during the window
            continue
        cores, periods = (y["cpu_s"] - x["cpu_s"]) / s, y["periods"] - x["periods"]
        c[n] = {"cores": round(cores, 2), "limit_cores": y["limit_cores"],
                "of_limit_pct": pct(cores / y["limit_cores"]) if y["limit_cores"] else None,
                "throttled_pct": pct((y["throttled"] - x["throttled"]) / periods) if periods else None,
                "io_some_pct": pct((y["io_some_s"] - x["io_some_s"]) / s), "io_full_pct": pct((y["io_full_s"] - x["io_full_s"]) / s)}
    return {"seconds": round(s, 1), "produced_per_s": round((b["end"] - a["end"]) / s), "committed_per_s": round((b["committed"] - a["committed"]) / s),
            "stored_per_s": round((b["rows"] - a["rows"]) / s), "lag_start": lag[0], "lag_end": lag[1],
            "lag_growth_rows_per_s": round((lag[1] - lag[0]) / s), "backlog_growth_rows_per_s": round((back[1] - back[0]) / s),
            "containers": c, "disk_busy_pct": None if None in (a["disk_busy_s"], b["disk_busy_s"]) else pct((b["disk_busy_s"] - a["disk_busy_s"]) / s)}


def text(w):
    out = ["%s s: produced %d rows/s, stored %d, committed %d; lag %d -> %d, growing %d rows/s; produced minus stored grows by %d rows/s"
           " (finer: commits move in jumps)" % (w["seconds"], w["produced_per_s"], w["stored_per_s"], w["committed_per_s"], w["lag_start"],
                                               w["lag_end"], w["lag_growth_rows_per_s"], w["backlog_growth_rows_per_s"])]
    for n, c in w["containers"].items():
        if n.startswith(("clickhouse-0", "clickhouse-keeper", "connect", "kafka-1")):
            out.append("%s: %s of %s cores%s, throttled in %s %% of the periods; waited for the disk: a task %s %% of the time, all of them %s %%" % (
                n, c["cores"], c["limit_cores"] or "unlimited", "" if c["of_limit_pct"] is None else " (%s %%)" % c["of_limit_pct"],
                "?" if c["throttled_pct"] is None else c["throttled_pct"], c["io_some_pct"], c["io_full_pct"]))
    out.append("disk busy %s %% of the time (all work on the host). Waiting for an fsync hardly shows in the waits above (a container that "
               "only synced: 0.9 %%): a low figure does not rule the disk out, see the fsync times per INSERT" % ("?" if w["disk_busy_pct"] is None else w["disk_busy_pct"]))
    return out
