#!/usr/bin/env python3
"""Drive one load-test run and report it (python3 stdlib, runs on the host).

Expects the stack up with loadtest/compose.override.yaml (loadtest/run.sh does that).
Starts the `loader` service, samples every LOADTEST_SAMPLE_S (10) seconds until the
loader exits, waits for the consumer lag to reach 0 (max LOADTEST_DRAIN_MAX_S, 300 s),
then writes loadtest/results/<UTC timestamp>/{report.txt,report.json} and prints the
text report. Exit 1 if sustained rows/s < 0.98 * LOADTEST_RATE or loss > 0.1 %.

Env: LOADTEST_COMPOSE (the docker compose command incl. -f files; set by run.sh),
     LOADTEST_RATE, LOADTEST_DURATION, CLICKHOUSE_HTTP_PORT, PROMETHEUS_PORT, .env.
"""
import datetime
import json
import os
import shlex
import statistics
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cardinality_check  # noqa: E402  (zipf runs: distinct counts vs E[distinct])
import fsync  # noqa: E402  (fsync settings, the sink's INSERTs, the disk)
import keeper  # noqa: E402  (Keeper's requests, memory and part lists)
import window  # noqa: E402  (offsets, and what held a container back, between two points)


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


ENV = load_env()
COMPOSE = shlex.split(ENV.get("LOADTEST_COMPOSE") or
                      "docker compose --env-file .env -f deploy/docker/compose.yaml "
                      "-f loadtest/compose.override.yaml")
PROJECT = ENV.get("COMPOSE_PROJECT_NAME", "docker")
CH = "http://127.0.0.1:%s/" % ENV.get("CLICKHOUSE_HTTP_PORT", "8123")
PROM = "http://127.0.0.1:%s/api/v1/query" % ENV.get("PROMETHEUS_PORT", "9090")
RATE = int(ENV.get("LOADTEST_RATE", "50000"))
DURATION = int(ENV.get("LOADTEST_DURATION", "600"))
SAMPLE_S = float(ENV.get("LOADTEST_SAMPLE_S", "10"))
WARMUP_S = float(ENV.get("LOADTEST_WARMUP_S") or 0)  # 0: 20 % of the run, at least 10 s
DRAIN_MAX_S = float(ENV.get("LOADTEST_DRAIN_MAX_S", "300"))
TIERS = ("loader", "kafka", "connect", "clickhouse", "other")


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


def sh(args, check=True):
    r = subprocess.run(args, cwd=ROOT, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError("%s failed: %s" % (" ".join(args), r.stderr.strip()[-500:]))
    return r.stdout


def ch(query):
    req = urllib.request.Request(CH, data=query.encode(), method="POST")
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read().decode().strip()


def prom(query):
    """Sum of an instant vector (None if empty or Prometheus unreachable)."""
    try:
        url = PROM + "?" + urllib.parse.urlencode({"query": query})
        with urllib.request.urlopen(url, timeout=10) as r:
            res = json.load(r)["data"]["result"]
        return sum(float(x["value"][1]) for x in res) if res else None
    except Exception:
        return None


def offsets(topic):
    out = sh(COMPOSE + ["exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx128m", "kafka",
                        "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:9092",
                        "--topic", topic, "--time", "-1"])
    res = {}
    for line in out.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[1].isdigit():
            res[int(parts[1])] = int(parts[2] or 0)
    return res


def tier(name):
    svc = name[len(PROJECT) + 1:] if name.startswith(PROJECT + "-") else name
    if svc.startswith("loader"):
        return "loader"
    if svc.startswith("kafka") and not svc.startswith("kafka-exporter"):
        return "kafka"
    if svc.startswith("connect"):
        return "connect"
    if svc.startswith("clickhouse"):
        return "clickhouse"
    return "other"


def cpu_by_tier():
    """CPU cores in use per tier (docker stats CPU% / 100)."""
    out = sh(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}"], check=False)
    cores = {t: 0.0 for t in TIERS}
    for line in out.splitlines():
        name, _, pct = line.partition("\t")
        if not name.startswith(PROJECT + "-"):
            continue
        try:
            cores[tier(name)] += float(pct.strip().rstrip("%")) / 100.0
        except ValueError:
            pass
    return cores


def point(where, base_rows, start_off, device):
    """One end of the window that window.between() compares."""
    out = sh(COMPOSE + ["exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx128m", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                        "--bootstrap-server", "kafka:9092", "--describe", "--group", "sanzu-connect"])
    rows = int(ch("SELECT count() FROM sanzu.flows WHERE " + where)) - base_rows
    p = {"wall": time.time(), "rows": rows, "containers": {}, "disk_busy_s": None}
    p["end"], p["committed"] = window.group_offsets(out, "flows-raw", start_off)
    for line in sh(["docker", "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}", "--filter",
                    "label=com.docker.compose.project=" + PROJECT]).splitlines():
        cid, name = line.split()
        for path in ("/sys/fs/cgroup/system.slice/docker-%s.scope" % cid, "/sys/fs/cgroup/docker/%s" % cid):
            try:
                p["containers"][name[len(PROJECT) + 1:]] = window.cgroup(path)
                break
            except (OSError, KeyError, ValueError):
                continue
    try:
        p["disk_busy_s"] = window.disk_busy_s(device) if device else None
    except (OSError, ValueError, IndexError):
        pass
    return p


def host_load():
    try:
        return float(open("/proc/loadavg").read().split()[0])
    except (OSError, ValueError):
        return None


def cgroup_cpu():
    """{service-instance: cumulative CPU seconds (user, sys)} of this project's containers, read
    from the host cgroup (exact, unlike docker stats samples). {} when the cgroup is not readable."""
    out = {}
    ids = sh(["docker", "ps", "-q", "--no-trunc", "--filter", "label=com.docker.compose.project=" + PROJECT],
             check=False).split()
    for cid in ids:
        name = sh(["docker", "inspect", "-f", "{{.Name}}", cid], check=False).strip().lstrip("/")
        for path in ("/sys/fs/cgroup/system.slice/docker-%s.scope/cpu.stat" % cid,
                     "/sys/fs/cgroup/docker/%s/cpu.stat" % cid):
            try:
                st = dict(l.split() for l in open(path))
                out[name[len(PROJECT) + 1:] if name.startswith(PROJECT + "-") else name] = [
                    int(st["user_usec"]) / 1e6, int(st["system_usec"]) / 1e6]
                break
            except (OSError, KeyError, ValueError):
                continue
    return out


def cgroup_mem_peak():
    """{service-instance: memory.peak bytes} (peak since the container started; the stack is fresh per run)."""
    out = {}
    ids = sh(["docker", "ps", "-q", "--no-trunc", "--filter", "label=com.docker.compose.project=" + PROJECT],
             check=False).split()
    for cid in ids:
        name = sh(["docker", "inspect", "-f", "{{.Name}}", cid], check=False).strip().lstrip("/")
        for path in ("/sys/fs/cgroup/system.slice/docker-%s.scope/memory.peak" % cid,
                     "/sys/fs/cgroup/docker/%s/memory.peak" % cid):
            try:
                out[name[len(PROJECT) + 1:] if name.startswith(PROJECT + "-") else name] = int(open(path).read())
                break
            except (OSError, ValueError):
                continue
    return out


def connect_metrics():
    """Scrape every Connect replica's /metrics: {replica: {sample name{labels}: value}} for the
    sanzu_sink_*, process and Go runtime series (Prometheus only reaches one replica)."""
    res = {}
    for cid in sh(COMPOSE + ["ps", "-q", "connect"], check=False).split():
        text = sh(["docker", "exec", cid, "wget", "-qO-", "http://127.0.0.1:4195/metrics"], check=False)
        m = {}
        for line in text.splitlines():
            if line.startswith(("sanzu_sink_", "process_", "go_gc_duration_seconds_count",
                                "go_gc_duration_seconds_sum", "go_goroutines", "go_memstats_heap_inuse",
                                "go_memstats_alloc_bytes_total", "input_received", "output_sent",
                                "output_batch_sent", "output_error")):
                try:
                    k, v = line.rsplit(" ", 1)
                    m[k] = float(v)
                except ValueError:
                    pass
        res[cid[:12]] = m
    return res


def sum_series(per_replica, prefix, label=None):
    tot = 0.0
    for m in per_replica.values():
        for k, v in m.items():
            if k == prefix or k.startswith(prefix + "{"):
                if label is None or label in k:
                    tot += v
    return tot


def top_by_label(samples, name, label):
    """{label value: highest value of the series in any sample and replica} of a /metrics series."""
    top = {}
    for s in samples:
        for m in s["cm"].values():
            for k, v in m.items():
                if k.startswith(name + "{") and label + '="' in k:
                    val = k.split(label + '="', 1)[1].split('"', 1)[0]
                    top[val] = max(top.get(val, 0.0), v)
    return top


def sink_trouble(samples):
    """Over the whole run (the stack is fresh): errors by class, the longest hold by reason as sampled, rollups not
    confirmed; counters are summed over the Connect replicas, each at its highest sample."""
    def total(name, label=None):
        out = {}
        for rep in {r for s in samples for r in s["cm"]}:
            one = [{"cm": {rep: s["cm"][rep]}} for s in samples if rep in s["cm"]]
            for k, v in top_by_label(one, name, label).items():
                out[k] = out.get(k, 0.0) + v
        return {k: int(v) for k, v in sorted(out.items()) if v}
    blocked = {k: r2(v, 1) for k, v in sorted(top_by_label(samples, "sanzu_sink_partition_blocked_seconds", "reason").items()) if v}
    return {"errors_by_class": total("sanzu_sink_errors_total", "class"),
            "heals_by_result": total("sanzu_sink_rollup_heals_total", "result"),
            "blocked_max_s_by_reason": blocked, "blocked_max_s": max(blocked.values()) if blocked else 0.0}


def lag_growth(steady):
    """Rows/s by which the consumer lag grows in the steady window (least squares); None with fewer than 3 samples."""
    p = [(s["t"], s["lag"]) for s in steady if s["lag"] is not None]
    if len(p) < 3:
        return None
    mt, ml = statistics.mean(t for t, _ in p), statistics.mean(l for _, l in p)
    var = sum((t - mt) ** 2 for t, _ in p)
    return sum((t - mt) * (l - ml) for t, l in p) / var if var else None


def query_log_split(t0, t1):
    """CPU (user+sys of the queries) and counts from system.query_log of both replicas for
    [t0, t1] (epoch s), by user and query kind, initial queries only (MV pushes are inside the
    INSERT's own counters). The sink has no log_comment: it is the user sanzu_ingest."""
    q = ("SELECT user, query_kind, count() AS n, "
         "round(sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6, 3) AS cpu_s, "
         "sum(read_rows) AS read_rows, sum(written_rows) AS written_rows, "
         "round(sum(query_duration_ms) / 1000, 2) AS wall_s FROM system.query_log "
         "WHERE type = 'QueryFinish' AND is_initial_query AND event_time >= toDateTime(%d) "
         "AND event_time <= toDateTime(%d) GROUP BY user, query_kind ORDER BY cpu_s DESC FORMAT JSONEachRow"
         % (t0, t1))
    # every sanzu_ingest query, initial or not: a lookup through clusterAllReplicas runs its remote half on the other
    # replica as a secondary query, and its CPU belongs to the sink's lookup cost
    shapes = ("SELECT user, query_kind, is_initial_query AS initial, normalized_query_hash AS h, count() AS n, "
              "round(sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6, 3) AS cpu_s, "
              "any(substring(query, 1, 160)) AS sample FROM system.query_log "
              "WHERE type = 'QueryFinish' AND user = 'sanzu_ingest' "
              "AND event_time >= toDateTime(%d) AND event_time <= toDateTime(%d) "
              "GROUP BY user, query_kind, initial, h ORDER BY cpu_s DESC LIMIT 40 FORMAT JSONEachRow" % (t0, t1))
    out = {}
    for rep in ("clickhouse-01", "clickhouse-02"):
        sh(COMPOSE + ["exec", "-T", rep, "clickhouse-client", "-q", "SYSTEM FLUSH LOGS"], check=False)
        def run(query):
            txt = sh(COMPOSE + ["exec", "-T", rep, "clickhouse-client", "-q", query], check=False)
            return [json.loads(l) for l in txt.splitlines() if l.strip()]
        total = run("SELECT count() AS n FROM system.query_log WHERE event_time >= toDateTime(%d) "
                    "AND event_time <= toDateTime(%d) FORMAT JSONEachRow" % (t0, t1))
        out[rep] = {"by_user_kind": run(q), "sink_shapes": run(shapes),
                    "query_log_rows": int(total[0]["n"]) if total else None}
    return out


def loader_running():
    cid = sh(COMPOSE + ["--profile", "loadtest", "ps", "-a", "-q", "loader"], check=False).strip()
    if not cid:
        return False, None
    st = sh(["docker", "inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", cid.split()[0]],
            check=False).split()
    return (st[0] == "true"), (int(st[1]) if len(st) > 1 else None)


def loader_active_s():
    """(seconds the loader container ran, FinishedAt epoch) or None if unknown."""
    cid = sh(COMPOSE + ["--profile", "loadtest", "ps", "-a", "-q", "loader"], check=False).split()
    if not cid:
        return None
    st = sh(["docker", "inspect", "-f", "{{.State.StartedAt}} {{.State.FinishedAt}}", cid[0]],
            check=False).split()
    try:
        a, b = (datetime.datetime.fromisoformat(x[:26].rstrip("Z") + "+00:00") for x in st[:2])
        return (b - a).total_seconds(), b.timestamp()
    except (ValueError, IndexError):
        return None


def pct(vals, p):
    if not vals:
        return None
    v = sorted(vals)
    return v[min(len(v) - 1, max(0, int(round(p / 100.0 * (len(v) - 1)))))]


def r2(x, n=2):
    return None if x is None else round(x, n)


def main():
    fleet = json.load(open(os.path.join(ROOT, "loadtest", "data", "fleet.json")))
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    fsync_mode = fsync.mode()
    fsync_start = fsync.read()
    bad = fsync.wrong(fsync_start, fsync_mode)
    if bad:  # no report: these numbers would carry the wrong label
        sys.exit("report: LOADTEST_FSYNC=%s is not in effect: %s" % (fsync_mode, "; ".join(bad)))
    disk = fsync.disk()
    pvp = fsync.view_setting()  # recorded only
    outdir = os.path.join(ROOT, "loadtest", "results", stamp)
    os.makedirs(outdir, exist_ok=True)

    start_off = offsets("flows-raw")
    dlq_start = sum(offsets("flows-dlq").values())
    t_start = time.time()
    load_start = host_load()
    connect_containers = []
    for cid in sh(COMPOSE + ["ps", "-q", "connect"], check=False).split():
        ref, iid = sh(["docker", "inspect", "-f", "{{.Config.Image}} {{.Image}}", cid], check=False).split()[:2]
        connect_containers.append({"container": cid[:12], "image_ref": ref, "image_id": iid})
    others = {}
    for n in sh(["docker", "ps", "--format", "{{.Names}}"], check=False).split():
        k = "-".join(n.split("-")[:2]) if n.startswith("sanzu-") else n.split("-")[0]
        others[k] = others.get(k, 0) + 1
    since = int(t_start) - 1  # rows of this run: time_received >= since (generator is off)
    where = "time_received >= toDateTime(%d)" % since
    base_rows = int(ch("SELECT count() FROM sanzu.flows WHERE " + where))
    produced_prom0 = prom('sum(kafka_topic_partition_current_offset{topic="flows-raw"})') or 0.0
    log("starting loader: %d flows/s for %d s (%d partitions)" % (RATE, DURATION, len(start_off)))
    sh(COMPOSE + ["--profile", "loadtest", "up", "-d", "--no-deps", "loader"])
    # the loader parses its record pool first (several seconds): production starts at
    # its first sent record (output_sent > 0 on its own metrics endpoint)
    t_prod = None
    while time.time() - t_start < 120:
        m = sh(COMPOSE + ["--profile", "loadtest", "exec", "-T", "loader", "wget", "-qO-",
                          "http://127.0.0.1:4195/metrics"], check=False)
        sent = sum(float(l.split()[-1]) for l in m.splitlines() if l.startswith("output_sent"))
        if sent > 0:
            t_prod = time.time()
            break
        if not loader_running()[0] and time.time() - t_start > 10:
            break
        time.sleep(0.5)
    t_prod = t_prod or t_start
    log("loader producing after %.1f s of start-up" % (t_prod - t_start))

    samples = []
    kp = []  # the two Keeper readings, each with the sink's INSERT counter: after the warm-up and before the loader stops
    kp_at = (t_prod - t_start + (WARMUP_S or max(10.0, 0.2 * DURATION)), t_prod - t_start + DURATION - 2.5 * SAMPLE_S)
    points, points_error = [], None  # at the same two moments, read before Keeper
    t_stop = None
    phase = "produce"
    stable_since = None
    last_rows = None
    while True:
        t0 = time.time()
        rows = int(ch("SELECT count() FROM sanzu.flows WHERE " + where)) - base_rows
        newest = ch("SELECT toUnixTimestamp(max(time_received)) FROM sanzu.flows WHERE " + where)
        ttq = (time.time() - float(newest)) if rows > 0 and newest not in ("", "0") else None
        lag = prom('sum(kafka_consumergroup_lag{consumergroup="sanzu-connect",topic="flows-raw"})')
        prod = prom('sum(kafka_topic_partition_current_offset{topic="flows-raw"})')
        cores = cpu_by_tier()
        cg = cgroup_cpu()
        cm = connect_metrics()
        running, code = loader_running()
        s = {"t": round(t0 - t_start, 1), "phase": phase, "rows": rows, "lag": lag, "cg": cg, "cm": cm,
             "wall": time.time(), "load": host_load(),
             "produced_prom": None if prod is None else prod - produced_prom0,
             "ttq_s": r2(ttq, 1), "cpu": {k: round(v, 2) for k, v in cores.items()}}
        samples.append(s)
        log("t=%5.0fs %-7s rows=%d lag=%s ttq=%s cpu=%s" % (
            s["t"], phase, rows, "?" if lag is None else int(lag),
            "?" if ttq is None else "%.0fs" % ttq,
            " ".join("%s:%.1f" % (k, v) for k, v in cores.items())))
        if phase == "produce" and running and len(kp) < 2 and s["t"] >= kp_at[len(kp)]:
            try:
                points.append(point(where, base_rows, start_off, disk["device"]))
            except Exception as e:
                points_error = str(e)
                log("offsets and limits: %s" % e)
            try:
                k = keeper.read(COMPOSE + ["exec", "-T"], fsync.REPLICAS, last=bool(kp))
                kp.append((k, sum_series(connect_metrics(), "sanzu_sink_inserts_total")))
            except Exception as e:  # the run must survive a failing Keeper reading
                log("keeper reading: %s" % e)
                kp.append(None)
        if phase == "produce" and not running and t0 - t_start > 5:
            t_stop = time.time()
            phase = "drain"
            log("loader exited (code %s); draining" % code)
            end_off = offsets("flows-raw")
            produced = sum(end_off[p] - start_off.get(p, 0) for p in end_off)
        if phase == "drain":
            if rows >= produced and (lag is None or lag == 0):
                break
            if rows != last_rows or stable_since is None:
                stable_since = time.time()
            if lag == 0 and time.time() - stable_since >= 30:
                break
            if time.time() - t_stop > DRAIN_MAX_S:
                log("drain timeout after %.0f s" % DRAIN_MAX_S)
                break
        last_rows = rows
        time.sleep(max(1.0, SAMPLE_S - (time.time() - t0)) if phase == "produce" else 5.0)

    t_end = time.time()
    rows = int(ch("SELECT count() FROM sanzu.flows WHERE " + where)) - base_rows
    end_off = offsets("flows-raw")
    part = {p: end_off[p] - start_off.get(p, 0) for p in sorted(end_off)}
    produced = sum(part.values())
    dlq = sum(offsets("flows-dlq").values()) - dlq_start
    _, loader_code = loader_running()
    la = loader_active_s()
    loader_active, loader_end = la if la else (None, t_stop)

    # time the last row became visible: first sample where rows reached the final count
    drain_s = None
    for s in samples:
        if s["t"] >= t_stop - t_start and s["rows"] >= rows:
            drain_s = s["t"] - (t_stop - t_start)
            break
    produce_s = t_stop - t_start

    # sustained ingest: rows/s between the end of warm-up (20 %, >= 10 s) and loader stop
    prod_off = t_prod - t_start
    warm = prod_off + (WARMUP_S or max(10.0, 0.2 * (produce_s - prod_off)))
    steady = [s for s in samples if warm <= s["t"] <= produce_s]
    sustained = None
    if len(steady) >= 2 and steady[-1]["t"] > steady[0]["t"]:
        sustained = (steady[-1]["rows"] - steady[0]["rows"]) / (steady[-1]["t"] - steady[0]["t"])
    elif rows:
        sustained = rows / (produce_s + (drain_s or 0))

    win = None
    if len(points) == 2:
        try:
            win = window.between(*points)
        except Exception as e:
            points_error = str(e)
    lags = [s["lag"] for s in samples if s["lag"] is not None]
    ttqs = [s["ttq_s"] for s in samples if s["ttq_s"] is not None and s["phase"] == "produce"]
    cpu = {}
    for t in TIERS:
        vals = [s["cpu"][t] for s in samples if s["phase"] == "produce" and s["t"] >= warm] or \
               [s["cpu"][t] for s in samples]
        cpu[t] = {"avg": r2(statistics.mean(vals)), "max": r2(max(vals))}

    # exact CPU and Connect metrics over the steady window (cgroup counters and /metrics deltas
    # between the first and last steady sample); query_log split of the same window
    exact = None
    if len(steady) >= 2 and steady[0]["cg"] and steady[-1]["cg"]:
        a, b = steady[0], steady[-1]
        d_rows = b["rows"] - a["rows"]
        d_wall = b["wall"] - a["wall"]
        cpu_s = {}
        for name, (u1, s1) in b["cg"].items():
            if name in a["cg"]:
                u0, s0 = a["cg"][name]
                cpu_s[name] = r2((u1 - u0) + (s1 - s0), 2)
        by = {}
        for name, v in cpu_s.items():
            key = "connect" if name.startswith("connect") else "keeper" if "keeper" in name else \
                "clickhouse" if name.startswith("clickhouse") else name.split("-")[0]
            by[key] = by.get(key, 0.0) + v
        cm0, cm1 = a["cm"], b["cm"]
        def dm(prefix, label=None):
            return sum_series(cm1, prefix, label) - sum_series(cm0, prefix, label)
        per_m = (lambda v: r2(1e6 * v / d_rows, 2)) if d_rows else (lambda v: None)
        exact = {
            "window_wall_s": r2(d_wall, 1), "rows": d_rows,
            "cpu_s_by_container": cpu_s, "cpu_s_by_tier": {k: r2(v, 2) for k, v in by.items()},
            "connect_cpu_s_per_1M_rows": per_m(by.get("connect", 0.0)),
            "clickhouse_cpu_s_per_1M_rows": per_m(by.get("clickhouse", 0.0)),
            "keeper_cpu_s_per_1M_rows": per_m(by.get("keeper", 0.0)),
            "connect_process_cpu_s": r2(dm("process_cpu_seconds_total"), 2),
            "connect_rss_bytes_end": sum_series(cm1, "process_resident_memory_bytes"),
            "connect_gc_cycles": dm("go_gc_duration_seconds_count"),
            "connect_alloc_bytes_per_row": r2(dm("go_memstats_alloc_bytes_total") / d_rows, 0) if d_rows else None,
            "sink": {k: r2(dm(n, l), 1) for k, n, l in (
                ("inserts", "sanzu_sink_inserts_total", None),
                ("rows_inserted", "sanzu_sink_rows_total", 'result="inserted"'),
                ("rows_already_stored", "sanzu_sink_rows_total", 'result="already_stored"'),
                ("rows_dlq", "sanzu_sink_rows_total", 'result="dlq"'),
                ("detail_lookups", "sanzu_sink_detail_lookups_total", None),
                ("lookup_rows_read", "sanzu_sink_lookup_rows_read_total", None),
                ("claims_lost", "sanzu_sink_claims_lost_total", None),
                ("settles", "sanzu_sink_settles_total", None),
                ("unverified_blocks", "sanzu_sink_unverified_blocks_total", None),
                ("rollups_unverified", "sanzu_sink_rollups_unverified_total", None),
                ("errors", "sanzu_sink_errors_total", None))},
            "sink_per_s": {},
        }
        for k, v in exact["sink"].items():
            exact["sink_per_s"][k] = r2(v / d_wall, 2)
        try:
            exact["query_log"] = query_log_split(int(a["wall"]), int(b["wall"]) + 1)
            exact["query_log_rows_per_hour"] = {
                r: (int(x["query_log_rows"] * 3600 / d_wall) if x.get("query_log_rows") else None)
                for r, x in exact["query_log"].items()}
        except Exception as e:  # the report must survive a failing query_log read
            exact["query_log_error"] = str(e)
        try:
            exact["inserts"] = fsync.summarise(fsync.collect(int(a["wall"]), int(b["wall"]) + 1), a["wall"], b["wall"])
        except Exception as e:
            exact["inserts_error"] = str(e)
    kp_d = kp_paths = None
    kp_text = "n/a: no two readings in this run"
    if len(kp) == 2 and None not in kp:
        try:
            n = kp[1][1] - kp[0][1]
            kp_d = keeper.between(kp[0][0], kp[1][0], n if n > 0 else None)
            kp_paths = keeper.by_path(COMPOSE + ["exec", "-T"], fsync.REPLICAS, kp_d)
            kp_text = keeper.text(kp_d, kp_paths)
            if kp_d["window"][0] - t_prod < 480:
                kp_d["lower_bound"] = True
                kp_text += ("\nGets per INSERT are a LOWER BOUND: merged parts stay listed for 480 s and this window began %d s "
                            "after the first record" % (kp_d["window"][0] - t_prod))
        except Exception as e:
            kp_text = "n/a: %s" % e
    load_end = host_load()
    loads = [s["load"] for s in steady if s["load"] is not None]
    try:
        fsync_end = fsync.read()
        fsync_bad = fsync.wrong(fsync_end, fsync_mode)
    except RuntimeError as e:
        fsync_end, fsync_bad = None, [str(e)]
    mem_peak = cgroup_mem_peak()
    counts = list(part.values())
    mean = statistics.mean(counts) if counts else 0
    miss = {}
    for line in ch("SELECT p, count() FROM sanzu.flows ARRAY JOIN enrich_missing AS p WHERE %s "
                   "GROUP BY p ORDER BY p FORMAT TSV" % where).splitlines():
        p, n = line.split("\t")
        miss[p] = round(int(n) / rows, 4) if rows else None
    for p in ("exporter", "interface", "geoip", "prefix"):
        miss.setdefault(p, 0.0)
    loss = max(0, produced - rows) / produced if produced else 1.0

    # zipf mode: the measured distinct counts must match E[distinct] (README
    # "Realistic cardinality"); the run fails if any field is off by more than 3 %
    card = None
    if fleet.get("cardinality") == "zipf":
        m_card, card_rows, card_ok = cardinality_check.check(fleet, since, ch)
        card = {"stored_rows": m_card, "tolerance_pct": cardinality_check.TOL_PCT,
                "pass": card_ok,
                "fields": {k: {"observed": o, "expected": round(e, 1),
                               "pct": round(p, 2), "ok": ok}
                           for k, o, e, p, ok in card_rows}}

    rep = {
        "timestamp_utc": stamp,
        "target_rate": RATE, "target_duration_s": DURATION,
        "knobs": {k: ENV.get(k) or d for k, d in (
            ("LOADTEST_CONNECT_REPLICAS", "1"), ("LOADTEST_CONNECT_CPUS", "4"),
            ("LOADTEST_CH_CPUS", "3"), ("LOADTEST_KAFKA_CPUS", "2"), ("LOADTEST_LOADER_CPUS", "1"),
            ("CONNECT_THREADS", "default"), ("CONNECT_BATCH_COUNT", "default"),
            ("CONNECT_MAX_IN_FLIGHT", "default"), ("CONNECT_CHECKPOINT_LIMIT", "default"),
            ("CONNECT_INPUT_BATCH_COUNT", "default"), ("CONNECT_INPUT_BATCH_PERIOD", "default"),
            ("LOADTEST_CONNECT_MEM", "3G"), ("SANZU_DELIVERY", "unset"), ("CONNECT_MEMORY_LIMIT", "unset"))},
        "fleet": {k: v for k, v in fleet.items() if k != "exporter_addresses"},
        "loader_exit_code": loader_code,
        "produce_s": r2(produce_s, 1),
        "loader_active_s": r2(loader_active, 1),
        "produced": produced,
        "loader_startup_s": r2(prod_off, 1),
        "produced_rate": r2(produced / max(1e-3, loader_end - t_prod), 0),
        "stored": rows, "loss_pct": r2(100.0 * loss, 4),
        # rows - produced only counts duplicates once the backlog is gone: while lag
        # remains, unconsumed records hide any duplicates (None = not drained).
        "duplicates": max(0, rows - produced) if (drain_s is not None or rows >= produced) else None,
        "sustained_rows_per_s": r2(sustained, 0),
        "steady_window_s": [r2(steady[0]["t"], 1), r2(steady[-1]["t"], 1)] if len(steady) >= 2 else None,
        "lag_max": max(lags) if lags else None, "lag_avg": r2(statistics.mean(lags), 0) if lags else None,
        # from Kafka itself at the two points of "window"; None if they could not be read (never Prometheus under this name)
        "lag_start": win and win["lag_start"], "lag_end": win and win["lag_end"],
        "lag_growth_rows_per_s": win and win["lag_growth_rows_per_s"],
        "lag_growth_prometheus": r2(lag_growth(steady), 0),
        "window": win, "window_error": points_error,
        "sink_trouble": sink_trouble(samples),
        "time_to_queryable_s": {"p50": pct(ttqs, 50), "p99": pct(ttqs, 99), "max": max(ttqs) if ttqs else None},
        "drain_s": r2(drain_s, 1),
        "cpu_cores": cpu,
        "host_load_1m": {"start": load_start, "end": load_end,
                         "steady_avg": r2(statistics.mean(loads)) if loads else None,
                         "steady_max": max(loads) if loads else None},
        "fsync": {"mode": int(fsync_mode), "ok": not fsync_bad, "settings": fsync_start, "settings_end": fsync_end},
        "parallel_view_processing": pvp,
        "disk": disk,
        "connect_containers": connect_containers,
        "mem_peak_bytes": mem_peak,
        "connect_mem_peak_bytes_max": max([v for k, v in mem_peak.items() if k.startswith("connect")] or [0]),
        "containers_up_at_start_by_stack": others,
        "other_stacks_up": sum(1 for k in others if k != PROJECT and k.startswith("sanzu-")),
        "exact": exact,
        "keeper": None if kp_d is None else dict(kp_d, paths=kp_paths),
        "partitions": {"count": len(counts), "non_empty": sum(1 for c in counts if c > 0),
                       "min": min(counts) if counts else 0, "max": max(counts) if counts else 0,
                       "mean": r2(mean, 1), "skew_max_over_mean": r2(max(counts) / mean if mean else None, 3),
                       "per_partition": part},
        "enrich_miss_ratio": miss,
        "dlq": dlq,
        "cardinality": card,
        "samples": samples,
    }
    fails = []
    if sustained is None or sustained < 0.98 * RATE:
        fails.append("sustained %s rows/s < 0.98 x %d" % (r2(sustained, 0), RATE))
    if loss > 0.001:
        fails.append("loss %.4f%% > 0.1%%" % (100 * loss))
    if fsync_bad:
        fails.append("fsync settings at the end are not LOADTEST_FSYNC=%s: %s" % (fsync_mode, "; ".join(fsync_bad)))
    if card is not None and not card["pass"]:
        for k, v in card["fields"].items():
            if not v["ok"]:
                fails.append("cardinality %s: %d uniqExact vs %.0f E[distinct] (%.1f%%, +-3%%)"
                             % (k, v["observed"], v["expected"], v["pct"]))
    rep["result"] = "PASS" if not fails else "FAIL"
    rep["failures"] = fails

    L = []
    L.append("Sanzu load test B (T5) %s: %s" % (stamp, rep["result"]))
    for f in fails:
        L.append("  FAIL: " + f)
    L.append("target            %d flows/s x %d s" % (RATE, DURATION))
    L.append("knobs             " + " ".join("%s=%s" % (k.replace("LOADTEST_", ""), v or "-")
                                              for k, v in rep["knobs"].items()))
    L.append("fleet             %d known + %d unknown exporters (90%% known, Zipf s=%s: top1 %.1f%%, "
             "top10 %.1f%% of flows), %d interfaces, %d own prefixes" % (
                 fleet["known_exporters"], fleet["unknown_exporters"], fleet["zipf_s"],
                 100 * fleet["top1_exporter_share"], 100 * fleet["top10_exporter_share"],
                 fleet["interfaces"], fleet["own_prefixes"]))
    L.append("produced          %d, loader ran %s s (first %s s: start-up) = %s flows/s (loader exit %s)" % (
        produced, rep["loader_active_s"], rep["loader_startup_s"], rep["produced_rate"], loader_code))
    L.append("stored            %d (loss %.4f%%, duplicates %s)" % (rows, 100 * loss,
             "n/a (not drained)" if rep["duplicates"] is None else rep["duplicates"]))
    L.append("sustained         %s rows/s into ClickHouse (steady window %s s)" % (
        rep["sustained_rows_per_s"], rep["steady_window_s"]))
    L.append("consumer lag      max %s, avg %s, growing %s rows/s in the steady window (Prometheus "
             "kafka_consumergroup_lag, 15 s scrape; over time: the timeline below; the figures to judge by are in the lines "
             "\"window\"). The sink has no gauge for waiting claims: lag and the longest hold stand in for it" % (
                 rep["lag_max"], rep["lag_avg"], rep["lag_growth_prometheus"]))
    for line in window.text(win) if win else ["n/a: %s" % (points_error or "the run was too short for two points")]:
        L.append("window            " + line)
    tr = rep["sink_trouble"]
    L.append("sink trouble      errors %s; longest hold %s s %s (sampled every %g s, shorter ones are missed); heals %s" % (
        tr["errors_by_class"] or 0, tr["blocked_max_s"], tr["blocked_max_s_by_reason"] or "", SAMPLE_S,
        tr["heals_by_result"] or 0))
    tq = rep["time_to_queryable_s"]
    L.append("time-to-queryable p50 %s s, p99 %s s, max %s s (now - newest time_received, while producing)"
             % (tq["p50"], tq["p99"], tq["max"]))
    L.append("drain             %s s after the loader stopped" % rep["drain_s"])
    L.append("cpu cores         " + "  ".join("%s avg %.2f max %.2f" % (t, cpu[t]["avg"], cpu[t]["max"])
                                              for t in TIERS))
    L.append("connect image    " + "; ".join("%s %s" % (c["image_ref"], c["image_id"][:19]) for c in connect_containers))
    L.append("memory.peak     " + "  ".join("%s %.0f MiB" % (k, v / 1048576.0) for k, v in sorted(mem_peak.items())
                                              if k.split("-")[0] in ("connect", "clickhouse", "kafka")))
    L.append("host load 1m    start %s, end %s, steady window avg %s max %s; containers up at start: %s" % (
        load_start, load_end, rep["host_load_1m"]["steady_avg"], rep["host_load_1m"]["steady_max"], ", ".join("%s x%d" % kv for kv in sorted(others.items()))))
    L.append("disk              %s %s (%s, write cache: %s), %s on %s, %s, %s GB free at start" % (
        disk["device"], disk["model"], disk["source"], disk["write_cache"], disk["fstype"], disk["docker_root"],
        disk["storage_driver"], disk["free_gb"]))
    L.append("fsync             LOADTEST_FSYNC=%s: %s; %d replicas, read back before and after: %s" % (
        fsync_mode, fsync.text(fsync_start), len(fsync.REPLICAS), "ok" if not fsync_bad else "DIFFERENT"))
    ins = (exact or {}).get("inserts")
    if ins:
        lt, pi = ins["latency_ms"], ins["per_insert"]
        L.append("sink INSERTs      %d (failed %d, sent again %d, secondary %d), running at once avg %s max %s, %s rows each; "
                 "ms p50 %s p95 %s p99 %s max %s" % (
            ins["n"], ins["failed"], ins["sent_again"], ins["secondary"], ins["running"]["avg"], ins["running"]["max"], ins["rows_per_insert"], lt["p50"], lt["p95"], lt["p99"], lt["max"]))
        L.append("syncs per INSERT  files %s (%s us), directories %s (%s us) (query_log; the times add up over threads)" % (
            pi["FileSync"], pi["FileSyncElapsedMicroseconds"], pi["DirectorySync"], pi["DirectorySyncElapsedMicroseconds"]))
        v = ins["views"]
        L.append("views             parallel_view_processing as sanzu_ingest %s, sent with INSERTs: %s (recorded, not changed); the six "
                 "part writes of an INSERT, medians of %d (%d others left out): %s at once at most, %s %% of the write time overlaps, "
                 "longest %s ms, sum %s ms, first start to last end %s ms" % (
                     "/".join(pvp.values()), ", ".join(ins["parallel_view_processing_sent"]) or "never", v["inserts"], v["other_inserts"],
                     v["writes_at_once_max"], v["overlap_pct"], v["longest_write_ms"], v["sum_of_writes_ms"],
                     v["first_start_to_last_end_ms"]))
        for k, what in (("written_parts", "written"), ("fetched_parts", "fetched")):
            p = ins[k]
            L.append("syncs per part    %s: %d parts, files %s, directories %s (part_log, six tables; undercounts files, 0 = no sync)" % (
                what, p["parts"], p["FileSync_per_part"], p["DirectorySync_per_part"]))
    elif exact:
        L.append("sink INSERTs      n/a: %s" % exact.get("inserts_error"))
    if exact:
        L.append("exact cpu        steady window %s s, %d rows: connect %s CPU-s/1M rows, clickhouse %s, keeper %s" % (
            exact["window_wall_s"], exact["rows"], exact["connect_cpu_s_per_1M_rows"],
            exact["clickhouse_cpu_s_per_1M_rows"], exact["keeper_cpu_s_per_1M_rows"]))
        L.append("sink metrics/s  " + " ".join("%s=%s" % kv for kv in exact["sink_per_s"].items()))
        for r, x in (exact.get("query_log") or {}).items():
            L.append("query_log %s rows %s; " % (r, x["query_log_rows"]) + "; ".join(
                "%s/%s n=%s cpu=%ss" % (u["user"], u["query_kind"], u["n"], u["cpu_s"])
                for u in x["by_user_kind"][:6]))
    for line in kp_text.splitlines():
        L.append("keeper            " + line)
    pp = rep["partitions"]
    L.append("partitions        %d/%d non-empty, min %d max %d mean %.1f, skew max/mean %s (K5)" % (
        pp["non_empty"], pp["count"], pp["min"], pp["max"], pp["mean"], pp["skew_max_over_mean"]))
    L.append("enrich miss ratio " + "  ".join("%s %.2f%%" % (k, 100 * (v or 0)) for k, v in sorted(miss.items())))
    L.append("dlq               %d records" % dlq)
    if card is not None:
        L.append("cardinality       " + "  ".join(
            "%s %d uniqExact vs %.0f E[distinct] (%.1f%%, %s)"
            % (k, v["observed"], v["expected"], v["pct"], "ok" if v["ok"] else "OFF")
            for k, v in card["fields"].items()) + "  (%d stored rows, +-3%%)" % card["stored_rows"])
    L.append("timeline (t s, rows, lag, ttq s, cpu loader/kafka/connect/clickhouse):")
    for s in samples:
        L.append("  %6.0f %-7s %10d %8s %5s  %s" % (
            s["t"], s["phase"], s["rows"], "?" if s["lag"] is None else int(s["lag"]),
            "?" if s["ttq_s"] is None else s["ttq_s"],
            "/".join("%.2f" % s["cpu"][t] for t in TIERS[:4])))
    L.append("results           %s" % os.path.relpath(outdir, ROOT))
    text = "\n".join(L) + "\n"
    open(os.path.join(outdir, "report.txt"), "w").write(text)
    json.dump(rep, open(os.path.join(outdir, "report.json"), "w"), indent=1)
    print(text, end="")
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
