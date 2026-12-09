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
    outdir = os.path.join(ROOT, "loadtest", "results", stamp)
    os.makedirs(outdir, exist_ok=True)

    start_off = offsets("flows-raw")
    dlq_start = sum(offsets("flows-dlq").values())
    t_start = time.time()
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
        running, code = loader_running()
        s = {"t": round(t0 - t_start, 1), "phase": phase, "rows": rows, "lag": lag,
             "produced_prom": None if prod is None else prod - produced_prom0,
             "ttq_s": r2(ttq, 1), "cpu": {k: round(v, 2) for k, v in cores.items()}}
        samples.append(s)
        log("t=%5.0fs %-7s rows=%d lag=%s ttq=%s cpu=%s" % (
            s["t"], phase, rows, "?" if lag is None else int(lag),
            "?" if ttq is None else "%.0fs" % ttq,
            " ".join("%s:%.1f" % (k, v) for k, v in cores.items())))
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
    warm = prod_off + max(10.0, 0.2 * (produce_s - prod_off))
    steady = [s for s in samples if warm <= s["t"] <= produce_s]
    sustained = None
    if len(steady) >= 2 and steady[-1]["t"] > steady[0]["t"]:
        sustained = (steady[-1]["rows"] - steady[0]["rows"]) / (steady[-1]["t"] - steady[0]["t"])
    elif rows:
        sustained = rows / (produce_s + (drain_s or 0))

    lags = [s["lag"] for s in samples if s["lag"] is not None]
    ttqs = [s["ttq_s"] for s in samples if s["ttq_s"] is not None and s["phase"] == "produce"]
    cpu = {}
    for t in TIERS:
        vals = [s["cpu"][t] for s in samples if s["phase"] == "produce" and s["t"] >= warm] or \
               [s["cpu"][t] for s in samples]
        cpu[t] = {"avg": r2(statistics.mean(vals)), "max": r2(max(vals))}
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
            ("LOADTEST_CONNECT_MEM", "3G"))},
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
        "time_to_queryable_s": {"p50": pct(ttqs, 50), "p99": pct(ttqs, 99), "max": max(ttqs) if ttqs else None},
        "drain_s": r2(drain_s, 1),
        "cpu_cores": cpu,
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
    L.append("consumer lag      max %s, avg %s (Prometheus kafka_consumergroup_lag, 15 s scrape)" % (
        rep["lag_max"], rep["lag_avg"]))
    tq = rep["time_to_queryable_s"]
    L.append("time-to-queryable p50 %s s, p99 %s s, max %s s (now - newest time_received, while producing)"
             % (tq["p50"], tq["p99"], tq["max"]))
    L.append("drain             %s s after the loader stopped" % rep["drain_s"])
    L.append("cpu cores         " + "  ".join("%s avg %.2f max %.2f" % (t, cpu[t]["avg"], cpu[t]["max"])
                                              for t in TIERS))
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
