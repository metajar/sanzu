#!/bin/sh
# Connect CPU/heap profiles of the load-test stack, per delivery mode and rate (task prod-perf, unit PP1).
#
#   loadtest/profile.sh [run]           bring the stack up per (mode, rate), drive the loader, capture, tear down
#   loadtest/profile.sh analyze <dir>   (re)write <dir>/analysis.md from the .pb.gz files already in <dir>
#
# For every mode in PROFILE_MODES (default "exactly-once at-least-once") and rate in PROFILE_RATES
# (default "8000 50000") it starts a FRESH stack (down -v first) exactly as loadtest/run.sh does (bench fleet data,
# Connect image built from this worktree, 2 replicas x 5 CPUs, 1G; loadtest/compose.override.yaml) plus
# loadtest/profile.override.yaml (Connect serves /debug/pprof on :4195). It starts the loader, waits PROFILE_WARMUP_S
# after the loader's first record, then over PROFILE_SECONDS (30) takes from EVERY Connect replica: a CPU profile,
# and at the window's end heap (after a GC, inuse), allocs, goroutine profiles, plus /metrics and the cgroup counters
# at both ends of the window, the environment (GOMEMLIMIT/GOGC as set) and the limits. Then it stops the loader and
# tears the stack down with volumes. Output: $PROFILE_OUT (default docs/benchmarks/results/profile-<UTC stamp>/)
#   <mode>-<rate>/{cpu,heap,allocs}-r<k>.pb.gz  goroutine-r<k>.txt  metrics-{start,end}-r<k>.txt.gz  env-r<k>.txt
#                 snap-{start,end}.json  summary.json  summary.txt
#   analysis.md (top-30 flat and cumulative, stage table, per run; written by `analyze`)
# Only .pb.gz, small text and gz files are written. Needs: docker compose, go (go tool pprof), python3.
#
# Docker: ONE stack at a time on this slot (.env). Do not run it before the lead grants the window.
# Knobs: PROFILE_MODES, PROFILE_RATES, PROFILE_WARMUP_S (90), PROFILE_SECONDS (30), PROFILE_OUT, PROFILE_REPLICAS (2),
#   PROFILE_CPUS (5), PROFILE_MEM (1G), PROFILE_SMOKE=1 (exactly-once only, 2000 flows/s, 15 s warm-up, 10 s profile,
#   output under $TMPDIR unless PROFILE_OUT is set; commit nothing from it), PROFILE_MAX_LOAD (host 1-min load that
#   is only recorded, not waited for), LOADTEST_CARDINALITY (pool by default, as docs/benchmarks/exactly-once.md).
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
cmd=${1:-run}

# ------------------------------------------------------------------------------------------------
# The helper (python3 stdlib): snapshots, pprof capture through `docker exec wget` (no host networking
# assumptions), per-run summary and the analysis. Written to a temp file so the shell stays POSIX.
# ------------------------------------------------------------------------------------------------
helper=$(mktemp "${TMPDIR:-/tmp}/profile-helper.XXXXXX")
trap 'rm -f "$helper"' EXIT
cat >"$helper" <<'PYEOF'
import gzip, json, os, re, shlex, subprocess, sys, threading, time, urllib.parse, urllib.request

ROOT = os.environ["PROFILE_ROOT"]
ENV = {}
if os.path.exists(os.path.join(ROOT, ".env")):
    for line in open(os.path.join(ROOT, ".env")):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            ENV[k] = v
ENV.update(os.environ)
COMPOSE = shlex.split(ENV.get("LOADTEST_COMPOSE", "docker compose --env-file .env -f deploy/docker/compose.yaml -f loadtest/compose.override.yaml"))
PROJECT = ENV.get("COMPOSE_PROJECT_NAME", "docker")
CH = "http://127.0.0.1:%s/" % ENV.get("CLICKHOUSE_HTTP_PORT", "8123")
PROM = "http://127.0.0.1:%s/api/v1/query" % ENV.get("PROMETHEUS_PORT", "9090")


def sh(args, check=True, binary=False, timeout=None):
    r = subprocess.run(args, cwd=ROOT, capture_output=True, timeout=timeout)
    if check and r.returncode != 0:
        raise RuntimeError("%s failed: %s" % (" ".join(args), r.stderr.decode(errors="replace")[-400:]))
    return r.stdout if binary else r.stdout.decode(errors="replace")


def ch(q):
    req = urllib.request.Request(CH, data=q.encode(), method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read().decode().strip()


def prom(q):
    try:
        with urllib.request.urlopen(PROM + "?" + urllib.parse.urlencode({"query": q}), timeout=10) as r:
            res = json.load(r)["data"]["result"]
        return sum(float(x["value"][1]) for x in res) if res else None
    except Exception:
        return None


def replicas():
    """[(r1, container id, name)], sorted by name: the stable replica numbering of every file."""
    out = []
    for cid in sh(COMPOSE + ["ps", "-q", "connect"], check=False).split():
        name = sh(["docker", "inspect", "-f", "{{.Name}}", cid], check=False).strip().lstrip("/")
        out.append((name, cid))
    out.sort()
    return [("r%d" % (i + 1), cid, name) for i, (name, cid) in enumerate(out)]


def get(cid, path, timeout):
    return sh(["docker", "exec", cid, "wget", "-T", str(int(timeout)), "-qO-", "http://127.0.0.1:4195" + path],
              check=False, binary=True, timeout=timeout + 30)


def cgroup(cid_full):
    d = {}
    for base in ("/sys/fs/cgroup/system.slice/docker-%s.scope/" % cid_full, "/sys/fs/cgroup/docker/%s/" % cid_full):
        try:
            st = dict(l.split() for l in open(base + "cpu.stat"))
            d = {k: int(st[k]) for k in ("usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec") if k in st}
            for f in ("memory.current", "memory.peak", "memory.max", "cpu.max"):
                try:
                    d[f] = open(base + f).read().strip()
                except OSError:
                    pass
            return d
        except OSError:
            continue
    return d


def parse_metrics(text):
    m = {}
    for line in text.splitlines():
        if line.startswith("#") or " " not in line:
            continue
        k, v = line.rsplit(" ", 1)
        try:
            m[k] = float(v)
        except ValueError:
            pass
    return m


def snap(out, label):
    meta = json.load(open(os.path.join(out, "meta.json")))
    s = {"label": label, "wall": time.time(), "loadavg": open("/proc/loadavg").read().split()[0]}
    s["rows"] = int(ch("SELECT count() FROM sanzu.flows WHERE time_received >= toDateTime(%d)" % meta["since"]))
    s["lag"] = prom('sum(kafka_consumergroup_lag{consumergroup="sanzu-connect",topic="flows-raw"})')
    s["produced"] = prom('sum(kafka_topic_partition_current_offset{topic="flows-raw"})')
    s["replicas"] = {}
    for r, cid, name in replicas():
        full = sh(["docker", "inspect", "-f", "{{.Id}}", cid], check=False).strip()
        text = get(cid, "/metrics", 20).decode(errors="replace")
        with gzip.open(os.path.join(out, "metrics-%s-%s.txt.gz" % (label, r)), "wt") as f:
            f.write(text)
        s["replicas"][r] = {"container": name, "cgroup": cgroup(full), "metrics": parse_metrics(text)}
    s["containers"] = {}
    for cid in sh(["docker", "ps", "-q", "--no-trunc", "--filter", "label=com.docker.compose.project=" + PROJECT], check=False).split():
        nm = sh(["docker", "inspect", "-f", "{{.Name}}", cid], check=False).strip().lstrip("/")
        s["containers"][nm[len(PROJECT) + 1:] if nm.startswith(PROJECT + "-") else nm] = cgroup(cid)
    json.dump(s, open(os.path.join(out, "snap-%s.json" % label), "w"))
    print("snap %s: rows=%d lag=%s" % (label, s["rows"], s["lag"]))


CPU = "ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']"


def chq(rep, query):
    txt = sh(COMPOSE + ["exec", "-T", rep, "clickhouse-client", "-q", query + " FORMAT JSONEachRow"], check=False)
    return [json.loads(l) for l in txt.splitlines() if l.strip()]


def chbreak(out):
    """ClickHouse CPU of both replicas over [snap-start, snap-end]: INSERTs (and, inside them, each materialized view),
    sink lookups/Detail selects, other queries, merges, replication fetches; the container cgroup CPU minus the
    attributed is 'the rest'. All from the system logs (flushed first)."""
    a = json.load(open(os.path.join(out, "snap-start.json")))
    b = json.load(open(os.path.join(out, "snap-end.json")))
    t0, t1 = int(a["wall"]), int(b["wall"]) + 1
    res = {"t0": t0, "t1": t1, "replicas": {}}
    for rep in ("clickhouse-01", "clickhouse-02"):
        sh(COMPOSE + ["exec", "-T", rep, "clickhouse-client", "-q", "SYSTEM FLUSH LOGS"], check=False)
        w = "event_time >= toDateTime(%d) AND event_time <= toDateTime(%d)" % (t0, t1)
        q = chq(rep, "SELECT user, query_kind AS kind, is_initial_query AS initial, count() AS n, round(sum(%s) / 1e6, 3) AS cpu_s, "
                     "round(sum(query_duration_ms) / 1000, 2) AS wall_s, sum(read_rows) AS read_rows, sum(written_rows) AS written_rows, "
                     "any(substring(query, 1, 90)) AS sample FROM system.query_log WHERE type = 'QueryFinish' AND %s "
                     "GROUP BY user, kind, initial, normalized_query_hash ORDER BY cpu_s DESC LIMIT 60" % (CPU, w))
        v = chq(rep, "SELECT view_name, view_type, count() AS n, round(sum(%s) / 1e6, 3) AS cpu_s, round(sum(view_duration_ms) / 1000, 2) AS wall_s, "
                     "sum(read_rows) AS read_rows, sum(written_rows) AS written_rows FROM system.query_views_log WHERE %s "
                     "GROUP BY view_name, view_type ORDER BY cpu_s DESC, wall_s DESC" % (CPU, w))
        pl = chq(rep, "SELECT event_type, table, count() AS n, round(sum(%s) / 1e6, 3) AS cpu_s, round(sum(duration_ms) / 1000, 2) AS wall_s, "
                      "sum(rows) AS rows, sum(read_rows) AS read_rows, sum(size_in_bytes) AS bytes FROM system.part_log "
                      "WHERE %s AND event_type != 'NewPart' GROUP BY event_type, table ORDER BY wall_s DESC" % (CPU, w))
        newp = chq(rep, "SELECT count() AS n, sum(rows) AS rows FROM system.part_log WHERE %s AND event_type = 'NewPart'" % w)
        parts = chq(rep, "SELECT max(c) AS max_parts_per_partition FROM (SELECT count() AS c FROM system.parts WHERE active AND database = 'sanzu' "
                         "AND table = 'flows_local' GROUP BY partition)")
        trace = []
        if os.environ.get("PROFILE_CH_TRACE") == "1":
            pre = ["clickhouse-client", "--allow_introspection_functions=1", "-q"]
            def tq(query):
                txt = sh(COMPOSE + ["exec", "-T", rep] + pre + [query + " FORMAT JSONEachRow"], check=False)
                return [json.loads(l) for l in txt.splitlines() if l.strip()]
            tw = "trace_type = 'CPU' AND %s" % w
            by_thread = tq("SELECT thread_name, count() AS samples, round(100 * count() / (SELECT count() FROM system.trace_log WHERE %s), 1) AS pct FROM system.trace_log WHERE %s GROUP BY thread_name ORDER BY samples DESC LIMIT 25" % (tw, tw))
            top_sym = tq("SELECT thread_name, demangle(addressToSymbol(trace[1])) AS leaf, count() AS samples FROM system.trace_log WHERE %s GROUP BY thread_name, leaf ORDER BY samples DESC LIMIT 40" % tw)
            trace = {"by_thread": by_thread, "top_leaf_symbols": top_sym,
                     "period_ns": ENV.get("PROFILE_CH_PROFILER_NS", "")}
        res["replicas"][rep] = {"trace": trace, "queries": q, "views": v, "part_log": pl, "new_parts": newp, "parts": parts}
    json.dump(res, open(os.path.join(out, "clickhouse.json"), "w"), indent=1)
    print("clickhouse.json written")


def ch_table(out):
    """(markdown, totals) of the ClickHouse CPU breakdown of one run directory."""
    c = json.load(open(os.path.join(out, "clickhouse.json")))
    a = json.load(open(os.path.join(out, "snap-start.json")))
    b = json.load(open(os.path.join(out, "snap-end.json")))
    wall = b["wall"] - a["wall"]
    rows = b["rows"] - a["rows"]
    cat = {}
    note = []
    for rep, d in c["replicas"].items():
        def add(k, cpu, n=0, wall_s=0.0):
            e = cat.setdefault(k, {"cpu": 0.0, "n": 0, "wall": 0.0})
            e["cpu"] += cpu; e["n"] += n; e["wall"] += wall_s
        for r in d["queries"]:
            if r["user"] == "sanzu_ingest" and r["kind"] == "Insert":
                add("INSERTs by the sink (all views run inside them)", r["cpu_s"], r["n"], r["wall_s"])
            elif r["user"] == "sanzu_ingest":
                add("sink lookups / Detail selects (initial + remote halves)", r["cpu_s"], r["n"], r["wall_s"])
            else:
                add("other queries (monitoring, harness counts, DDL)", r["cpu_s"], r["n"], r["wall_s"])
        for r in d["part_log"]:
            if r["event_type"] == "MergePartsStart":
                continue
            if r["event_type"] in ("MergeParts", "MutatePart"):
                add("merges (%s) %s" % (r["event_type"], r["table"]), r["cpu_s"], r["n"], r["wall_s"])
            elif r["event_type"] == "DownloadPart":
                add("replication fetches (DownloadPart, all tables; part_log records no CPU for them)", r["cpu_s"], r["n"], r["wall_s"])
            else:
                add("part_log %s %s" % (r["event_type"], r["table"]), r["cpu_s"], r["n"], r["wall_s"])
    views = {}
    for rep, d in c["replicas"].items():
        for r in d["views"]:
            e = views.setdefault((r["view_name"], r["view_type"]), {"cpu": 0.0, "n": 0, "wall": 0.0, "written": 0})
            e["cpu"] += r["cpu_s"]; e["n"] += r["n"]; e["wall"] += r["wall_s"]; e["written"] += r["written_rows"]
    cg = 0.0
    cgk = {}
    for k in b["containers"]:
        if (k.startswith("clickhouse") or "keeper" in k) and k in a["containers"] and b["containers"][k] and a["containers"][k]:
            v = (b["containers"][k]["usage_usec"] - a["containers"][k]["usage_usec"]) / 1e6
            cgk[k] = v
    ch_cg = sum(v for k, v in cgk.items() if k.startswith("clickhouse"))
    keeper = sum(v for k, v in cgk.items() if "keeper" in k)
    att = sum(e["cpu"] for e in cat.values())
    per = lambda x: "%.1f" % (x * 1e6 / rows) if rows else "-"
    L = ["| ClickHouse work (both replicas, window %.0f s, %d rows stored) | CPU s | CPU-us per row | share of ClickHouse cgroup CPU | events | wall s |" % (wall, rows), "|---|---:|---:|---:|---:|---:|"]
    for k, e in sorted(cat.items(), key=lambda kv: -kv[1]["cpu"]):
        L.append("| %s | %.2f | %s | %.1f %% | %d | %.1f |" % (k, e["cpu"], per(e["cpu"]), 100 * e["cpu"] / ch_cg if ch_cg else 0, e["n"], e["wall"]))
    L.append("| the rest (cgroup CPU minus the attributed: background threads, replication/Keeper clients, parts moves, logging, server) | %.2f | %s | %.1f %% | | |" % (ch_cg - att, per(ch_cg - att), 100 * (ch_cg - att) / ch_cg if ch_cg else 0))
    L.append("| **ClickHouse containers, cgroup CPU** | **%.2f** | **%s** | 100 %% | | |" % (ch_cg, per(ch_cg)))
    L.append("| Keeper, cgroup CPU (not in the line above) | %.2f | %s | | | |" % (keeper, per(keeper)))
    L += ["", "Materialized views (query_views_log, both replicas; their CPU is already inside the INSERT line; `-` = ProfileEvents not recorded for views):", "",
          "| view | type | pushes | CPU s | CPU-us per row | wall s | rows written |", "|---|---|---:|---:|---:|---:|---:|"]
    for (nm, ty), e in sorted(views.items(), key=lambda kv: (-kv[1]["cpu"], -kv[1]["wall"])):
        L.append("| %s | %s | %d | %s | %s | %.1f | %d |" % (nm, ty, e["n"], "%.2f" % e["cpu"] if e["cpu"] else "-", per(e["cpu"]) if e["cpu"] else "-", e["wall"], e["written"]))
    npn = sum(d["new_parts"][0]["n"] for d in c["replicas"].values() if d["new_parts"])
    mp = [d["parts"][0]["max_parts_per_partition"] for d in c["replicas"].values() if d["parts"]]
    L += ["", "New parts in the window: %s; max active parts in one flows_local partition at the end: %s. Sample statements: %s" % (
        npn, mp, "; ".join("%s/%s: `%s`" % (r["user"], r["kind"], r["sample"][:70]) for r in c["replicas"]["clickhouse-01"]["queries"][:4]))]
    return "\n".join(L), {"clickhouse_cgroup_cpu_s": ch_cg, "keeper_cpu_s": keeper, "attributed_cpu_s": att, "rows": rows,
                          "cpu_s_per_1M_rows": ch_cg * 1e6 / rows if rows else None, "categories": cat}


def capture(out, secs):
    res = {}
    def one(r, cid):
        res[r] = get(cid, "/debug/pprof/profile?seconds=%d" % secs, secs + 60)
    ts = []
    for r, cid, _ in replicas():
        t = threading.Thread(target=one, args=(r, cid))
        t.start()
        ts.append(t)
    for t in ts:
        t.join()
    for r, data in res.items():
        open(os.path.join(out, "cpu-%s.pb.gz" % r), "wb").write(data)
        print("cpu-%s.pb.gz %d bytes" % (r, len(data)))
        if len(data) < 200:
            sys.exit("CPU profile of %s is empty: debug endpoints on?" % r)


def heap(out):
    for r, cid, name in replicas():
        open(os.path.join(out, "heap-%s.pb.gz" % r), "wb").write(get(cid, "/debug/pprof/heap?gc=1", 60))
        open(os.path.join(out, "allocs-%s.pb.gz" % r), "wb").write(get(cid, "/debug/pprof/allocs", 60))
        g = get(cid, "/debug/pprof/goroutine?debug=1", 30).decode(errors="replace")
        open(os.path.join(out, "goroutine-%s.txt" % r), "w").write(g)
        e = sh(["docker", "exec", cid, "env"], check=False)
        e = "\n".join(l for l in e.splitlines() if re.match(r"(GO|CONNECT_|SANZU_|KAFKA_TOPIC)", l))
        ins = sh(["docker", "inspect", "-f", "image={{.Config.Image}} id={{.Image}} memory={{.HostConfig.Memory}} nanocpus={{.HostConfig.NanoCpus}}", cid], check=False)
        open(os.path.join(out, "env-%s.txt" % r), "w").write(name + "\n" + ins + e + "\n")


def num(m, name, label=None):
    t = 0.0
    for k, v in m.items():
        if k == name or k.startswith(name + "{"):
            if label is None or label in k:
                t += v
    return t


def summary(out):
    a = json.load(open(os.path.join(out, "snap-start.json")))
    b = json.load(open(os.path.join(out, "snap-end.json")))
    wall = b["wall"] - a["wall"]
    rows = b["rows"] - a["rows"]
    S = {"window_s": round(wall, 2), "rows_stored": rows, "rows_per_s": round(rows / wall, 1),
         "loadavg_start": a["loadavg"], "loadavg_end": b["loadavg"],
         "lag_start": a["lag"], "lag_end": b["lag"], "replicas": {}}
    tot_cpu = 0.0
    for r in sorted(b["replicas"]):
        ra, rb = a["replicas"][r], b["replicas"][r]
        ma, mb = ra["metrics"], rb["metrics"]
        ca, cb = ra["cgroup"], rb["cgroup"]
        cpu = (cb["usage_usec"] - ca["usage_usec"]) / 1e6 if cb and ca else None
        proc = num(mb, "process_cpu_seconds_total") - num(ma, "process_cpu_seconds_total")
        d = lambda n, l=None: num(mb, n, l) - num(ma, n, l)
        x = {"cgroup_cpu_s": cpu, "process_cpu_s": round(proc, 2),
             "cores": round((cpu if cpu is not None else proc) / wall, 2),
             "input_received": d("input_received"), "gc_cycles": d("go_gc_duration_seconds_count"),
             "gc_pause_s": round(d("go_gc_duration_seconds_sum"), 3),
             "alloc_bytes": d("go_memstats_alloc_bytes_total"), "mallocs": d("go_memstats_mallocs_total"),
             "throttled_periods": (cb.get("nr_throttled", 0) - ca.get("nr_throttled", 0)) if cb and ca else None,
             "periods": (cb.get("nr_periods", 0) - ca.get("nr_periods", 0)) if cb and ca else None,
             "throttled_s": round((cb.get("throttled_usec", 0) - ca.get("throttled_usec", 0)) / 1e6, 2) if cb and ca else None,
             "gogc_percent": num(mb, "go_gc_gogc_percent"), "gomemlimit_bytes": num(mb, "go_gc_gomemlimit_bytes"),
             "gomaxprocs": num(mb, "go_sched_gomaxprocs_threads"), "next_gc_bytes_end": num(mb, "go_memstats_next_gc_bytes"),
             "heap_inuse_bytes_end": num(mb, "go_memstats_heap_inuse_bytes"), "heap_alloc_bytes_end": num(mb, "go_memstats_heap_alloc_bytes"),
             "goroutines_end": num(mb, "go_goroutines"), "threads_end": num(mb, "go_threads"),
             "rss_bytes_end": num(mb, "process_resident_memory_bytes"),
             "cgroup_memory_current": cb.get("memory.current"), "cgroup_memory_peak": cb.get("memory.peak"),
             "cgroup_memory_max": cb.get("memory.max"), "cgroup_cpu_max": cb.get("cpu.max"),
             "sink_inserted": d("sanzu_sink_rows_total", 'result="inserted"'),
             "sink_already_stored": d("sanzu_sink_rows_total", 'result="already_stored"'),
             "sink_inserts": d("sanzu_sink_inserts_total"), "processors": {},
             "flow_fallback": d("sanzu_flow_fallback_total"), "flow_fallback_total_end": num(mb, "sanzu_flow_fallback_total")}
        for k in mb:
            mo = re.match(r'processor_latency_ns_sum\{label="([^"]*)",path="([^"]*)"\}$', k)
            if mo:
                lab = mo.group(1)
                x["processors"][lab] = x["processors"].get(lab, 0.0) + (mb[k] - ma.get(k, 0.0))
        gp = os.path.join(out, "goroutine-%s.txt" % r)
        if os.path.exists(gp):
            m = re.match(r"goroutine profile: total (\d+)", open(gp).readline())
            x["goroutine_profile_total"] = int(m.group(1)) if m else None
        tot_cpu += (cpu if cpu is not None else proc)
        S["replicas"][r] = x
    S["flow_fallback_window"] = sum(x["flow_fallback"] for x in S["replicas"].values())
    S["connect_cpu_s"] = round(tot_cpu, 2)
    S["connect_cores"] = round(tot_cpu / wall, 2)
    S["connect_cpu_us_per_row_stored"] = round(tot_cpu * 1e6 / rows, 1) if rows else None
    recv = sum(x["input_received"] for x in S["replicas"].values())
    S["rows_consumed"] = recv
    S["connect_cpu_us_per_row_consumed"] = round(tot_cpu * 1e6 / recv, 1) if recv else None
    S["alloc_bytes_per_row"] = round(sum(x["alloc_bytes"] for x in S["replicas"].values()) / recv) if recv else None
    S["mallocs_per_row"] = round(sum(x["mallocs"] for x in S["replicas"].values()) / recv, 1) if recv else None
    if os.path.exists(os.path.join(out, "clickhouse.json")):
        _, t = ch_table(out)
        S["clickhouse"] = {k: v for k, v in t.items() if k != "categories"}
    json.dump(S, open(os.path.join(out, "summary.json"), "w"), indent=1)
    L = ["window %.1f s, rows stored %d (%.0f/s), consumed (input_received) %d (%.0f/s), host load %s -> %s, lag %s -> %s" % (
        wall, rows, rows / wall, recv, recv / wall, a["loadavg"], b["loadavg"], a["lag"], b["lag"]),
        "Connect CPU %.1f s = %.2f cores; CPU-us per stored row %s, per consumed row %s; alloc bytes/row %s, mallocs/row %s" % (
            tot_cpu, tot_cpu / wall, S["connect_cpu_us_per_row_stored"], S["connect_cpu_us_per_row_consumed"],
            S["alloc_bytes_per_row"], S["mallocs_per_row"])]
    L.append("sanzu_flow_fallback_total over the window: %s (counter at window end per replica: %s)" % (
        S["flow_fallback_window"], [x["flow_fallback_total_end"] for x in S["replicas"].values()]))
    if "clickhouse" in S:
        L.append("ClickHouse cgroup CPU %.1f s = %.1f CPU-s per 1M rows (attributed from the logs %.1f s); Keeper %.1f s" % (
            S["clickhouse"]["clickhouse_cgroup_cpu_s"], S["clickhouse"]["cpu_s_per_1M_rows"] or 0, S["clickhouse"]["attributed_cpu_s"], S["clickhouse"]["keeper_cpu_s"]))
    for r, x in S["replicas"].items():
        L.append("%s: cores %.2f, gc cycles %d (%.2f/s) pause %.3f s, throttled %s of %s periods (%s s), GOGC %s GOMEMLIMIT %s MiB GOMAXPROCS %s, "
                 "heap_inuse %.0f MiB next_gc %.0f MiB rss %.0f MiB cgroup mem %s/%s, goroutines %s" % (
                     r, x["cores"], x["gc_cycles"], x["gc_cycles"] / wall, x["gc_pause_s"], x["throttled_periods"], x["periods"], x["throttled_s"],
                     x["gogc_percent"], x["gomemlimit_bytes"] / 1048576, x["gomaxprocs"], x["heap_inuse_bytes_end"] / 1048576,
                     x["next_gc_bytes_end"] / 1048576, x["rss_bytes_end"] / 1048576, x["cgroup_memory_current"], x["cgroup_memory_max"],
                     x.get("goroutine_profile_total")))
    open(os.path.join(out, "summary.txt"), "w").write("\n".join(L) + "\n")
    print("\n".join(L))


# ---------------------------------------------------------------- analysis
# Stack classification (per CPU sample). A sample is GC if any frame is a GC worker/assist/sweep function;
# otherwise it belongs to the stage of the frame nearest the leaf that matches a rule below; no match: runtime
# (scheduler, futex, netpoll...) when the leaf is in package runtime, else "other". Rules are regexes on the
# function name as printed by `go tool pprof -traces`. Bloblang processors share one interpreter, so their cost
# shows as "bloblang interpreter" and is split by each processor's measured latency (processor_latency_ns sum).
GC_RE = re.compile(r"runtime\.(gcBgMarkWorker|gcDrain|gcAssistAlloc|gcAssistAlloc1|gcMarkDone|gcMarkTermination|gcStart|bgsweep|bgscavenge|sweepone|"
                   r"markroot|markrootBlock|markrootSpans|scanobject|scanblock|scanstack|greyobject|gcResetMarkState|gcSweep|gcControllerState|finishsweep_m|"
                   r"\(\*sweepLocked\)|\(\*mspan\)\.sweep|gcWakeAllAssists|freeSpecial|gcMarkRootPrepare|gcParkAssist)")
RULES = [
    ("native sanzu_flow: protobuf decode", re.compile(r"build/connect/flow\.(decodeRecord|decodeFlow|varint|lenDelimited|hasLargeField|\(\*check\))")),
    ("native sanzu_flow: enrich_geoip lookup", re.compile(r"build/connect/flow\.(\(\*proc\)\.geoLook|geoSpecial|v4Special|asn|toIP|geoBucket)")),
    ("native sanzu_flow: enrich_prefix lookup", re.compile(r"build/connect/flow\.(\(\*proc\)\.prefLook|prefBucket)")),
    ("native sanzu_flow: enrich_plugins (Bloblang plugins run)", re.compile(r"build/connect/flow\.run\b")),
    ("native sanzu_flow: normalize + exporter/interface lookups + row JSON build", re.compile(r"build/connect/flow\.(\(\*proc\)\.(build|apply|flush|setAge)|appendIP|appendJSONString|key|secs|metaInt|\(\*scratch\))")),
    ("native sanzu_flow: other (batch plumbing, fallback)", re.compile(r"build/connect/flow\.")),
    ("sink: ClickHouse lookups", re.compile(r"sanzu/enrichers/sink\.\(\*HTTPBackend\)\.(Lookup|Detail|selectJSON|lookupParams|PartRows|PartOrigins|FetchesPending|provablyOld)|sink\..*[Ll]ookup")),
    ("sink: HTTP body (INSERT)", re.compile(r"sanzu/enrichers/sink\.\(\*HTTPBackend\)\.(do|once|Insert)\b|net/http\.|crypto/tls\.|compress/(gzip|flate)|net\.\(\*(netFD|conn|TCPConn)\)|internal/poll\.")),
    ("sink: JSON field scan", re.compile(r"sinkout\.(intField|timeReceived|\(\*output\)\.toRow)|encoding/json\.(Unmarshal|\(\*decodeState\)|checkValid|\(\*scanner\)|stateInString|stateBeginValue)")),
    ("sanzu_block", re.compile(r"sinkout\.\(\*block\)|sinkout\.\(\*budget\)|sink\.\(\*budget\)")),
    ("sink: other (claims, scheduling, settle)", re.compile(r"sanzu/enrichers/(build/connect/)?sink|sinkout\.")),
    ("enrich_plugins: sanzu engine (Go)", re.compile(r"sanzu/enrichers/(build/connect/)?engine|sanzu/enrichers/(sdk|netbox|customer|remote|template)")),
    ("enrich_geoip: mmdb lookup", re.compile(r"maxminddb|geoip2|oschwald")),
    ("protobuf decode", re.compile(r"impl/protobuf|protoreflect|dynamicpb|google\.golang\.org/protobuf|protocompile|jhump/protoreflect|protoparse")),
    ("compact: JSON serialize", re.compile(r"encoding/json\.(Marshal|\(\*encodeState\)|[a-zA-Z]*Encoder|appendString|appendHTMLEscape|Compact|compact|HTMLEscape)|goccy/go-json|json-iterator|sonic|\(\*Part\)\.(AsBytes|MarshalJSON)|message\.encodeJSON|message\.\(\*Part\)\.AsBytes|message\.\(\*messageData\)\.(AsBytes|writeIOReader)|gabs\.\(\*Container\)\.(Bytes|MarshalJSON)")),
    ("kafka input", re.compile(r"kgo\.|franz-go|impl/kafka|kerr\.|kmsg\.|klauspost/compress|pierrec/lz4|xdg-go/scram|segmentio/kafka")),
    ("bloblang interpreter", re.compile(r"bloblang|internal/bloblang|/query\.|mapping\.|/parser\.|public/service\.\(\*MessageBatch\)\.(BloblangQuery|BloblangExecutor)")),
    ("bloblang interpreter", re.compile(r"internal/value\.|message\.\(\*(messageData|Part)\)\.(ShallowCopy|DeepCopy|SetStructured|SetBytes|AsStructured)")),
]
# only when no rule above matched anywhere in the stack (the framework and metrics code is the generic caller of everything)
GENERIC = [
    ("metrics (prometheus)", re.compile(r"prometheus|client_golang|\.\(\*metrics\)\.|metrics\.")),
    ("pipeline framework (batching, ack, transactions)", re.compile(r"redpanda-data/benthos|redpanda-data/connect|/public/service\.|internal/(component|pipeline|stream|batch|transaction|message)")),
]
BLOBLANG_SPLIT = ["decode_prepare", "normalize", "enrich_exporter", "enrich_interface", "enrich_geoip", "enrich_prefix", "enrich_plugins", "dlq_restore"]


def pprof(args):
    r = subprocess.run(["go", "tool", "pprof"] + args, capture_output=True, text=True, cwd=ROOT)
    if r.returncode != 0:
        raise RuntimeError("pprof %s: %s" % (args, r.stderr[-300:]))
    return r.stdout


def classify(frames):
    """frames: leaf first."""
    for f in frames:
        if GC_RE.search(f):
            return "GC (mark, sweep, assist, scavenge)"
    for f in frames:
        for name, rx in RULES:
            if rx.search(f):
                return name
    for f in frames:
        for name, rx in GENERIC:
            if rx.search(f):
                return name
    return "runtime: scheduler/other (no GC)" if frames and frames[0].startswith("runtime.") else "other (unattributed)"


def traces(files):
    """[(ms, [frames leaf first])] of a (merged) CPU profile."""
    text = pprof(["-traces"] + files)
    out = []
    cur = None
    for line in text.splitlines():
        if line.startswith("-----------"):
            if cur:
                out.append(cur)
            cur = None
            continue
        if not line.strip():
            continue
        if cur is None:
            mo = re.match(r"\s*([\d.]+)(ns|us|ms|s|m)\s+(.*\S)\s*$", line)
            if not mo:
                continue
            v = float(mo.group(1)) * {"ns": 1e-6, "us": 1e-3, "ms": 1.0, "s": 1e3, "m": 6e4}[mo.group(2)]
            cur = (v, [mo.group(3)])
        else:
            cur[1].append(line.strip())
    if cur:
        out.append(cur)
    return out


def fmt_top(files, cum, sample=None, n=30):
    a = ["-top", "-nodecount=%d" % n] + (["-cum"] if cum else []) + (["-sample_index=" + sample] if sample else [])
    t = pprof(a + files)
    return "\n".join(l for l in t.splitlines() if not l.startswith(("File:", "Build ID:", "Time:")))


def analyze(d):
    runs = sorted(x for x in os.listdir(d) if os.path.isdir(os.path.join(d, x)) and os.path.exists(os.path.join(d, x, "summary.json")))
    md = ["# Connect profile analysis (generated by `loadtest/profile.sh analyze`)", "",
          "Directory `%s`. Each run: CPU profiles of both Connect replicas merged (`go tool pprof` on both files), 30 s window." % os.path.basename(d.rstrip("/")), ""]
    stage_tables = {}
    for run in runs:
        rd = os.path.join(d, run)
        S = json.load(open(os.path.join(rd, "summary.json")))
        cpu = sorted(os.path.join(rd, f) for f in os.listdir(rd) if f.startswith("cpu-") and f.endswith(".pb.gz"))
        heaps = sorted(os.path.join(rd, f) for f in os.listdir(rd) if f.startswith("heap-") and f.endswith(".pb.gz"))
        allocs = sorted(os.path.join(rd, f) for f in os.listdir(rd) if f.startswith("allocs-") and f.endswith(".pb.gz"))
        rel = lambda fs: [os.path.relpath(f, ROOT) for f in fs]
        md += ["## %s" % run, "", "```", open(os.path.join(rd, "summary.txt")).read().rstrip(), "```", ""]
        md += ["### Top 30 flat (CPU, both replicas)", "```", fmt_top(rel(cpu), False), "```", "",
               "### Top 30 cumulative (CPU, both replicas)", "```", fmt_top(rel(cpu), True), "```", ""]
        if heaps:
            md += ["### Heap in use after GC (top 15 by inuse_space, both replicas)", "```", fmt_top(rel(heaps), False, "inuse_space", 15), "```", ""]
        if allocs:
            md += ["### Allocation (top 15 by alloc_space since process start, both replicas)", "```", fmt_top(rel(allocs), False, "alloc_space", 15), "```", ""]
        if os.path.exists(os.path.join(rd, "clickhouse.json")):
            md += ["### ClickHouse CPU breakdown", "", ch_table(rd)[0], ""]
            cj = json.load(open(os.path.join(rd, "clickhouse.json")))
            for rep, dd in cj["replicas"].items():
                tr_ = dd.get("trace")
                if tr_:
                    md += ["#### %s system.trace_log CPU samples (server-wide, period %s ns)" % (rep, tr_["period_ns"]), "", "| thread name | samples | % |", "|---|---:|---:|"]
                    md += ["| %s | %s | %s |" % (x["thread_name"], x["samples"], x["pct"]) for x in tr_["by_thread"][:15]]
                    md += ["", "Top leaf symbols: " + "; ".join("%s `%s` %s" % (x["thread_name"], x["leaf"][:70], x["samples"]) for x in tr_["top_leaf_symbols"][:12]), ""]
        tr = traces(rel(cpu))
        total = sum(v for v, _ in tr) or 1.0
        by = {}
        leaf = {}
        for v, fr in tr:
            c = classify(fr)
            by[c] = by.get(c, 0.0) + v
            if c.startswith("other") or c.startswith("runtime:"):
                leaf[fr[0]] = leaf.get(fr[0], 0.0) + v
        # bloblang interpreter split by measured processor latency
        lat = {}
        for x in S["replicas"].values():
            for lab, v in x["processors"].items():
                lat[lab] = lat.get(lab, 0.0) + v
        weights = {l: lat.get(l, 0.0) for l in BLOBLANG_SPLIT}
        wt = sum(weights.values())
        stages = {}
        for c, v in by.items():
            if c == "bloblang interpreter" and wt > 0:
                for l, w in weights.items():
                    stages["bloblang: " + l] = stages.get("bloblang: " + l, 0.0) + v * w / wt
            else:
                stages[c] = stages.get(c, 0.0) + v
        stage_tables[run] = (S, stages, total, by, lat)
        md += ["### Stage attribution (CPU samples %.1f s; stack-derived, bloblang split by processor latency)" % (total / 1e3), "",
               "| stage | CPU s | % | CPU-us per stored row | attributed by |", "|---|---:|---:|---:|---|"]
        rows = S["rows_stored"] or 0
        for c, v in sorted(stages.items(), key=lambda kv: -kv[1]):
            md.append("| %s | %.2f | %.1f | %s | %s |" % (c, v / 1e3, 100 * v / total, "%.1f" % (v * 1e3 / rows) if rows else "-",
                      "**latency ratio** (processor_latency_ns share of the bloblang interpreter stack bucket)" if c.startswith("bloblang: ") else "stack frames"))
        bl = by.get("bloblang interpreter", 0.0)
        ma = sum(v for v, fr in tr if any("mallocgc" in f for f in fr))
        md += ["", "Stack-only view (no latency split): bloblang interpreter, unsplit = %.2f s (%.1f %%). Inclusive samples with `runtime.mallocgc` in the stack: %.1f %% "
               "(allocation cost, charged to the stage that allocates; GC work itself is the GC row)." % (bl / 1e3, 100 * bl / total, 100 * ma / total)]
        md += ["", "Raw stack buckets: " + ", ".join("%s %.1f %%" % (c, 100 * v / total) for c, v in sorted(by.items(), key=lambda kv: -kv[1])), "",
               "processor_latency_ns sums over the window (s, both replicas; nested labels overlap): " +
               ", ".join("%s %.1f" % (l, v / 1e9) for l, v in sorted(lat.items(), key=lambda kv: -kv[1])[:20]), "",
               "Largest unattributed/runtime leaf functions (refine RULES with these): " +
               ", ".join("`%s` %.1f %%" % (f, 100 * v / total) for f, v in sorted(leaf.items(), key=lambda kv: -kv[1])[:12]), ""]
    # comparison table across runs
    if stage_tables:
        names = list(stage_tables)
        allst = []
        for run in names:
            for c in stage_tables[run][1]:
                if c not in allst:
                    allst.append(c)
        allst.sort(key=lambda c: -sum(stage_tables[r][1].get(c, 0.0) / stage_tables[r][2] for r in names))
        md += ["## Stage table, all runs (CPU-us per stored row; share of CPU in brackets)", "",
               "| stage | " + " | ".join(names) + " |", "|---|" + "---:|" * len(names)]
        for c in allst:
            cells = []
            for r in names:
                S, st, tot, _, _ = stage_tables[r]
                v = st.get(c, 0.0)
                rows = S["rows_stored"] or 0
                cells.append("%s (%.1f %%)" % ("%.1f" % (v * 1e3 / rows) if rows else "-", 100 * v / tot))
            md.append("| %s%s | %s |" % (c, " (by latency ratio)" if c.startswith("bloblang: ") else "", " | ".join(cells)))
        md.append("| **total (profile samples)** | " + " | ".join("%.1f" % (stage_tables[r][2] * 1e3 / stage_tables[r][0]["rows_stored"]) if stage_tables[r][0]["rows_stored"] else "-" for r in names) + " |")
        md.append("| ClickHouse cgroup CPU-us per stored row (both replicas) | " + " | ".join(str(round(stage_tables[r][0]["clickhouse"]["cpu_s_per_1M_rows"], 1)) if stage_tables[r][0].get("clickhouse") and stage_tables[r][0]["clickhouse"]["cpu_s_per_1M_rows"] else "-" for r in names) + " |")
        md.append("| cgroup CPU-us per stored row | " + " | ".join(str(stage_tables[r][0]["connect_cpu_us_per_row_stored"]) for r in names) + " |")
        md.append("")
    open(os.path.join(d, "analysis.md"), "w").write("\n".join(md) + "\n")
    print("wrote", os.path.join(d, "analysis.md"))


if __name__ == "__main__":
    c = sys.argv[1]
    if c == "snap":
        snap(sys.argv[2], sys.argv[3])
    elif c == "capture":
        capture(sys.argv[2], int(sys.argv[3]))
    elif c == "chbreak":
        chbreak(sys.argv[2])
    elif c == "heap":
        heap(sys.argv[2])
    elif c == "summary":
        summary(sys.argv[2])
    elif c == "analyze":
        analyze(os.path.abspath(sys.argv[2]))
    else:
        sys.exit("unknown helper command " + c)
PYEOF
py() { PROFILE_ROOT="$root" python3 "$helper" "$@"; }

if [ "$cmd" = analyze ]; then
  [ $# -ge 2 ] || { echo "usage: loadtest/profile.sh analyze <profile dir>" >&2; exit 2; }
  py analyze "$2"
  exit 0
fi
[ "$cmd" = run ] || { echo "usage: loadtest/profile.sh [run|analyze <dir>]" >&2; exit 2; }

# ------------------------------------------------------------------------------------------------ run
if [ "${PROFILE_SMOKE:-0}" = 1 ]; then
  modes=${PROFILE_MODES:-exactly-once}; rates=${PROFILE_RATES:-2000}
  warm=${PROFILE_WARMUP_S:-15}; secs=${PROFILE_SECONDS:-10}
  out=${PROFILE_OUT:-${TMPDIR:-/tmp}/profile-smoke-$(date -u +%Y%m%dT%H%M%SZ)}
else
  modes=${PROFILE_MODES:-exactly-once at-least-once}; rates=${PROFILE_RATES:-8000 50000}
  warm=${PROFILE_WARMUP_S:-90}; secs=${PROFILE_SECONDS:-30}
  out=${PROFILE_OUT:-docs/benchmarks/results/profile-$(date -u +%Y%m%dT%H%M%SZ)}
fi
case $out in /*) ;; *) out=$root/$out ;; esac
mkdir -p "$out"

env_arg=""
[ -f .env ] && env_arg="--env-file .env"
export LOADTEST_COMPOSE="docker compose $env_arg -f deploy/docker/compose.yaml -f loadtest/compose.override.yaml -f loadtest/profile.override.yaml"
if [ "${LOADTEST_ENRICHERS:-0}" = 1 ]; then
  export LOADTEST_COMPOSE="docker compose $env_arg -f deploy/docker/compose.yaml -f deploy/docker/enrichers-demo.yaml -f loadtest/compose.override.yaml -f loadtest/enrichers.override.yaml -f loadtest/profile.override.yaml"
fi
# the same Connect CPU and memory as docs/benchmarks/exactly-once.md: 2 replicas x 5 CPUs, 1G
export LOADTEST_CONNECT_REPLICAS=${PROFILE_REPLICAS:-2} LOADTEST_CONNECT_CPUS=${PROFILE_CPUS:-5}
export LOADTEST_CONNECT_MEM=${PROFILE_MEM:-1G} CONNECT_MEMORY_LIMIT=${PROFILE_MEM:-1G}
# a private image tag (docker tags are global on this host): built once from this worktree, reused by every run
SANZU_VERSION="pp1-$(git rev-parse --short HEAD)"
export SANZU_VERSION

teardown() {
  $LOADTEST_COMPOSE --profile loadtest down -v --remove-orphans >/dev/null 2>&1 || true
}
trap 'teardown; rm -f "$helper"' EXIT
trap 'exit 130' INT TERM

python3 loadtest/gen_data.py >/dev/null
python3 loadtest/enrichers_seed.py customers loadtest/data/src loadtest/data/gen/customers.csv
loadtest/check_record.sh
docker rmi -f "sanzu-connect:$SANZU_VERSION" >/dev/null 2>&1 || true
build_flag=--build
{
  echo "profile run $(date -u +%Y-%m-%dT%H:%M:%SZ)  commit $(git rev-parse HEAD)  image sanzu-connect:$SANZU_VERSION"
  echo "modes: $modes  rates: $rates  warm-up ${warm}s after the loader's first record  profile ${secs}s  connect ${LOADTEST_CONNECT_REPLICAS} x ${LOADTEST_CONNECT_CPUS} CPUs, $LOADTEST_CONNECT_MEM"
  echo "host 1-min load at start: $(cut -d' ' -f1 /proc/loadavg)  cpus: $(nproc)  kernel: $(uname -r)  go: $(go version)"
  echo "other containers up: $(docker ps --format '{{.Names}}' | grep -v "^$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' .env)-" | tr '\n' ' ')"
} >"$out/RUNINFO.txt"

# PROFILE_CELLS="mode:rate[:pipeline] ..." (e.g. "exactly-once:8000:bloblang exactly-once:8000:native") replaces modes x rates;
# the pipeline (CONNECT_PIPELINE, reaches Connect through compose.override.yaml) is then part of the directory name;
# PROFILE_TAG=<text> is appended to it (e.g. a CONNECT_INPUT_BATCH_COUNT=10000 run exported by the caller).
cells=${PROFILE_CELLS:-}
if [ -z "$cells" ]; then
  for mode in $modes; do for rate in $rates; do cells="$cells $mode:$rate:"; done; done
fi
for cell in $cells; do
    mode=${cell%%:*}; rest=${cell#*:}; rate=${rest%%:*}; pipe=${rest#*:}
    name=$(echo "$mode" | sed 's/exactly-once/eo/;s/at-least-once/alo/')-$rate
    if [ -n "$pipe" ]; then name=$name-$pipe; CONNECT_PIPELINE=$pipe; else CONNECT_PIPELINE=; fi
    [ -n "${PROFILE_TAG:-}" ] && name=$name-$PROFILE_TAG
    export CONNECT_PIPELINE
    rd=$out/$name
    mkdir -p "$rd"
    echo "=== $name: SANZU_DELIVERY=$mode, $rate flows/s ($(date -u +%H:%M:%S), host load $(cut -d' ' -f1 /proc/loadavg))"
    export SANZU_DELIVERY=$mode LOADTEST_RATE=$rate
    # the loader runs until stopped below; its config only needs a duration longer than the whole capture
    export LOADTEST_DURATION=$((warm + secs + 300))
    python3 loadtest/gen_data.py >/dev/null
    teardown
    $LOADTEST_COMPOSE up -d --wait --quiet-pull $build_flag
    build_flag=""
    # since = a second before the loader starts: rows of this run are time_received >= since (the generator is off)
    since=$(( $(date +%s) - 1 ))
    printf '{"since": %s, "mode": "%s", "rate": %s, "pipeline": "%s"}\n' "$since" "$mode" "$rate" "${CONNECT_PIPELINE:-default}" >"$rd/meta.json"
    $LOADTEST_COMPOSE --profile loadtest up -d --no-deps loader
    # production starts at the loader's first sent record (it parses its record pool first)
    t0=$(date +%s); producing=0
    while [ $(( $(date +%s) - t0 )) -lt 120 ]; do
      sent=$($LOADTEST_COMPOSE --profile loadtest exec -T loader wget -qO- http://127.0.0.1:4195/metrics 2>/dev/null | awk '/^output_sent/ {s+=$NF} END {print s+0}')
      [ "${sent:-0}" -gt 0 ] 2>/dev/null && { producing=1; break; }
      sleep 1
    done
    [ "$producing" = 1 ] || { echo "profile: the loader never produced" >&2; exit 1; }
    echo "loader producing; warm-up ${warm}s"
    sleep "$warm"
    py snap "$rd" start
    py capture "$rd" "$secs"
    py snap "$rd" end
    py chbreak "$rd"
    py heap "$rd"
    py summary "$rd"
    $LOADTEST_COMPOSE logs --no-color --tail 20 connect >"$rd/connect-log-tail.txt" 2>&1 || true
    $LOADTEST_COMPOSE --profile loadtest stop loader >/dev/null 2>&1 || true
    teardown
done
echo "profile: captured under $out"
py analyze "$out"
echo "profile: done; the stack is down (volumes removed)"
