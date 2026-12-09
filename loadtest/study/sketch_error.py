#!/usr/bin/env python3
"""T10: error of uniqCombined64Merge(P) vs uniqExact, over seeds (python3 stdlib + ClickHouse HTTP).

  python3 loadtest/study/sketch_error.py synthetic [--seeds 40] [--precisions 12,14,17]
  python3 loadtest/study/sketch_error.py dataset   [--precisions 12,14,17]   per exporter-hour on sanzu.flows_local
  python3 loadtest/study/sketch_error.py insert-cost [--reps 5]             INSERT CPU of 50k rows into flows_local
                                                                           with vs without the two sketch MVs
  python3 loadtest/study/sketch_error.py pick      [--seeds 40]              synthetic + dataset, pick rule, error string

Synthetic: addresses are IPv6 values built from cityHash64(seed, i) inside ClickHouse.
  single   one sketch over c distinct addresses, c in 1e2..1e6 (truth = c)
  day      288 x 5m states merged into 1 day: each state holds 2000 draws from a pool of 1e5 addresses
  month    720 x 1h states merged into 30 days: each state holds 5000 draws from a pool of 1e6 addresses
The truth of the merged patterns is uniqExact over the same rows. Report RMSE and max |rel error| (percent)
per (P, pattern, cardinality). Pick rule: smallest P whose RMSE <= 1.0 % in every configuration with
cardinality >= 1000; if none, 17. ClickHouse port: CLICKHOUSE_HTTP_PORT from ./.env (or the environment).
"""
import argparse
import math
import os
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CARDS = [100, 1000, 10000, 100000, 1000000]
# (name, buckets, draws per bucket, pool size)
MERGES = [("day (288 x 5m)", 288, 2000, 100000), ("month (720 x 1h)", 720, 5000, 1000000)]
RMSE_LIMIT = 1.0
THREADS = 4


def port():
    p = os.environ.get("CLICKHOUSE_HTTP_PORT")
    if not p:
        try:
            for line in open(os.path.join(ROOT, ".env")):
                if line.startswith("CLICKHOUSE_HTTP_PORT="):
                    p = line.split("=", 1)[1].strip()
        except OSError:
            pass
    return p or "8123"


def q(sql, comment=""):
    extra = "&log_comment=" + comment if comment else ""
    req = urllib.request.Request(f"http://localhost:{port()}/?max_threads={THREADS}{extra}", data=sql.encode())
    try:
        with urllib.request.urlopen(req, timeout=3600) as r:
            return r.read().decode()
    except urllib.error.HTTPError as e:
        sys.exit(f"ClickHouse error: {e.read().decode()[:600]}")


def addr(seed, x):
    return (f"toIPv6(toFixedString(concat(reinterpretAsString(cityHash64({seed}, {x})), "
            f"reinterpretAsString(cityHash64({seed} + 1000003, {x}))), 16))")


def stats(errs):
    rmse = math.sqrt(sum(e * e for e in errs) / len(errs))
    return rmse, max(abs(e) for e in errs)


def rel(est, truth):
    return 100.0 * (est - truth) / truth


def single(p, card, seeds):
    rows = q(f"SELECT intDiv(number, {card}) AS seed, uniqCombined64({p})({addr('seed', f'number % {card}')}) "
             f"FROM numbers({seeds * card}) GROUP BY seed FORMAT TSV")
    return [rel(int(e), card) for _, e in (l.split("\t") for l in rows.splitlines())]


def merged(p, buckets, draws, pool, seeds):
    gen = (f"SELECT intDiv(number, {buckets * draws}) AS seed, intDiv(number % {buckets * draws}, {draws}) AS b, "
           f"{addr('seed', f'cityHash64(b, number % {draws}) % {pool}')} AS a FROM numbers({seeds * buckets * draws})")
    est = q(f"SELECT seed, uniqCombined64Merge({p})(st) FROM (SELECT seed, b, uniqCombined64State({p})(a) AS st "
            f"FROM ({gen}) GROUP BY seed, b) GROUP BY seed ORDER BY seed FORMAT TSV")
    truth = q(f"SELECT seed, uniqExact(a) FROM ({gen}) GROUP BY seed ORDER BY seed FORMAT TSV")
    e = [int(l.split("\t")[1]) for l in est.splitlines()]
    t = [int(l.split("\t")[1]) for l in truth.splitlines()]
    return [rel(a, b) for a, b in zip(e, t)], sum(t) / len(t)


def run_synthetic(precisions, seeds):
    out = []  # (P, config, cardinality, rmse, max)
    for p in precisions:
        for c in CARDS:
            r, m = stats(single(p, c, seeds))
            out.append((p, "single sketch", c, r, m))
            print(f"  .. P={p} single c={c}: RMSE {r:.3f} % max {m:.3f} %", file=sys.stderr, flush=True)
        for name, b, d, pool in MERGES:
            errs, card = merged(p, b, d, pool, seeds)
            r, m = stats(errs)
            out.append((p, name, int(card), r, m))
            print(f"  .. P={p} {name}: RMSE {r:.3f} % max {m:.3f} %", file=sys.stderr, flush=True)
    return out


def run_zipf_sim(precisions, seeds):
    """Stand-in for the shared dataset: `seeds` exporter-hours of 300,000 flows whose addresses follow a
    power law over a pool (rank = floor(pool * u^4), u uniform): heavy head, long tail, like the zipf mode."""
    out = []
    flows = 300000
    for pool in (200000, 2000000):
        for p in precisions:
            gen = (f"SELECT intDiv(number, {flows}) AS seed, "
                   f"{addr('seed', f'toUInt64(floor({pool} * pow(cityHash64(seed, number) / 18446744073709551615., 4)))')} AS a "
                   f"FROM numbers({seeds * flows})")
            est = q(f"SELECT seed, uniqCombined64({p})(a), uniqExact(a) FROM ({gen}) GROUP BY seed FORMAT TSV")
            pairs = [tuple(map(int, l.split("\t")[1:])) for l in est.splitlines()]
            r, m = stats([rel(e, t) for e, t in pairs])
            out.append((p, f"zipf-sim hour, pool {pool}", int(sum(t for _, t in pairs) / len(pairs)), r, m, len(pairs)))
            print(f"  .. P={p} zipf-sim pool={pool}: RMSE {r:.3f} % max {m:.3f} %", file=sys.stderr, flush=True)
    return out


def state_bytes(precisions):
    """Bytes per sketch row on disk (compressed / uncompressed): 200 rows, each a state over c distinct addresses."""
    print(f"{'P':>3} {'addresses/row':>14} {'bytes/row on disk':>18} {'uncompressed':>13}")
    for p in precisions:
        for c in (10, 100, 1000, 10000, 100000, 1000000):
            rows = 200 if c <= 100000 else 40
            q("DROP TABLE IF EXISTS default.sk_bytes")
            q(f"CREATE TABLE default.sk_bytes (k UInt32, s AggregateFunction(uniqCombined64({p}), IPv6)) ENGINE = MergeTree ORDER BY k")
            q(f"INSERT INTO default.sk_bytes SELECT intDiv(number, {c}) AS k, uniqCombined64State({p})({addr('k', f'number % {c}')}) "
              f"FROM numbers({rows * c}) GROUP BY k")
            q("OPTIMIZE TABLE default.sk_bytes FINAL")
            r = q("SELECT sum(data_compressed_bytes), sum(data_uncompressed_bytes), sum(rows) FROM system.parts "
                  "WHERE database = 'default' AND table = 'sk_bytes' AND active FORMAT TSV").split("\t")
            print(f"{p:>3} {c:>14} {int(r[0]) / int(r[2]):>18.0f} {int(r[1]) / int(r[2]):>13.0f}")
    q("DROP TABLE IF EXISTS default.sk_bytes")


def run_dataset(precisions):
    """Per exporter-hour: sketch of src and dst on sanzu.flows_local vs uniqExact."""
    out = []
    for col in ("src_addr", "dst_addr"):
        for p in precisions:
            rows = q(f"SELECT uniqExact({col}) AS t, uniqCombined64({p})({col}) AS e FROM sanzu.flows_local "
                     f"GROUP BY exporter_address, toStartOfHour(time_received) HAVING t >= 1000 FORMAT TSV")
            pairs = [tuple(map(int, l.split("\t"))) for l in rows.splitlines()]
            if not pairs:
                continue
            r, m = stats([rel(e, t) for t, e in pairs])
            out.append((p, f"dataset exporter-hour {col}", int(sum(t for t, _ in pairs) / len(pairs)), r, m, len(pairs)))
    return out




MVS = ("flows_distinct_5m_mv", "flows_distinct_1h_mv")


def insert_cost(reps):
    """Paired alternating: 50,000 rows into flows_local on the replica behind the HTTP port, MVs attached
    (rollups + sketches) vs the sketch MVs detached on that replica (rollups stay). CPU time = user + system
    microseconds of the INSERT query. The rows are removed afterwards."""
    marker = f"STUDY-INSERT-COST-{os.getpid()}"
    h0 = "(toStartOfHour(now()) - 172800)"
    ins = (f"INSERT INTO sanzu.flows_local (time_received, time_flow_start, time_flow_end, sampling_rate, flow_type, "
           f"exporter_address, in_if_index, out_if_index, in_if_boundary, out_if_boundary, src_addr, dst_addr, "
           f"src_port, dst_port, ip_version, proto, bytes, packets) SELECT {h0} + number % 3600, {h0} + number % 3600, "
           f"{h0} + number % 3600, 1, '{marker}', toIPv6(concat('::ffff:10.0.0.', toString(number % 50))), "
           f"toUInt32(number % 4), toUInt32(number % 3), if(number % 2 = 0, 'external', 'internal'), 'internal', "
           f"toIPv6(toFixedString(concat(reinterpretAsString(cityHash64(number % 40000)), reinterpretAsString(1)), 16)), "
           f"toIPv6(toFixedString(concat(reinterpretAsString(cityHash64(number % 9000)), reinterpretAsString(2)), 16)), "
           f"toUInt16(number % 60000), 443, 6, 6, 1000, 3 FROM numbers(50000)")
    res = {"with": [], "without": []}
    load = []
    try:
        for r in range(reps):
            for arm in (("with", "without") if r % 2 == 0 else ("without", "with")):
                if arm == "without":
                    for m in MVS:
                        q(f"DETACH TABLE sanzu.{m}")
                try:
                    qid = f"{marker}-{r}-{arm}"
                    q(ins, comment=qid)
                    row = [""]
                    for _ in range(15):
                        q("SYSTEM FLUSH LOGS")
                        row = q(f"SELECT ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'], "
                                f"query_duration_ms FROM system.query_log WHERE type = 'QueryFinish' "
                                f"AND log_comment = '{qid}' ORDER BY event_time DESC LIMIT 1 FORMAT TSV").split("\t")
                        if row[0]:
                            break
                        time.sleep(1)
                    if not row[0]: sys.exit(f"no query_log row for {qid}")
                    res[arm].append((int(row[0]) / 1000.0, int(row[1])))
                    load.append((arm, open("/proc/loadavg").read().split()[0]))
                finally:
                    if arm == "without":
                        for m in MVS:
                            q(f"ATTACH TABLE sanzu.{m}")
    finally:
        for t in ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local"):
            q(f"ALTER TABLE sanzu.{t} DELETE WHERE flow_type = '{marker}' SETTINGS mutations_sync = 1")
        cutoff = int(q("SELECT toUnixTimestamp(now()) - 86400"))
        for t in ("flows_distinct_5m_local", "flows_distinct_1h_local"):
            q(f"ALTER TABLE sanzu.{t} DELETE WHERE "
              f"toString(exporter_address) LIKE '::ffff:10.0.0.%' AND time_received < {cutoff} SETTINGS mutations_sync = 1")
    print(f"{'arm':>8} {'rep':>4} {'CPU ms':>9} {'duration ms':>12}   load1")
    for arm in ("with", "without"):
        for i, (cpu, dur) in enumerate(res[arm]):
            ld = [l for a, l in load if a == arm][i]
            print(f"{arm:>8} {i:>4} {cpu:>9.1f} {dur:>12}   {ld}")
    for arm in ("with", "without"):
        c = sorted(x for x, _ in res[arm])
        print(f"{arm}: median CPU {c[len(c) // 2]:.1f} ms for 50,000 rows")
    cw, co = sorted(x for x, _ in res["with"]), sorted(x for x, _ in res["without"])
    print(f"sketch MVs add {cw[len(cw) // 2] - co[len(co) // 2]:.1f} ms CPU "
          f"({100.0 * (cw[len(cw) // 2] / co[len(co) // 2] - 1):+.1f} %) per 50,000 rows")


def show(rows):
    print(f"{'P':>3}  {'configuration':<34} {'mean card':>10} {'RMSE %':>8} {'max |err| %':>12}  n")
    for r in rows:
        n = r[5] if len(r) > 5 else ""
        print(f"{r[0]:>3}  {r[1]:<34} {r[2]:>10} {r[3]:>8.3f} {r[4]:>12.3f}  {n}")


def pick(rows, precisions):
    for p in sorted(precisions):
        if all(r[3] <= RMSE_LIMIT for r in rows if r[0] == p and r[2] >= 1000):
            return p
    return 17


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["synthetic", "dataset", "zipf-sim", "state-bytes", "pick", "insert-cost"])
    ap.add_argument("--seeds", type=int, default=40)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--precisions", default="12,14,17")
    a = ap.parse_args()
    ps = [int(x) for x in a.precisions.split(",")]
    if a.mode == "insert-cost":
        return insert_cost(a.reps)
    rows = []
    if a.mode in ("synthetic", "pick"):
        rows += run_synthetic(ps, a.seeds)
    if a.mode == "state-bytes":
        return state_bytes(ps)
    if a.mode == "zipf-sim":
        rows += run_zipf_sim(ps, a.seeds)
    if a.mode in ("dataset", "pick"):
        rows += run_dataset(ps)
    show(rows)
    if a.mode == "pick":
        p = pick(rows, ps)
        sel = [r for r in rows if r[0] == p and r[2] >= 1000]
        rm = math.sqrt(sum(r[3] ** 2 for r in sel) / len(sel))
        print(f"\npick: P = {p} (smallest P with RMSE <= {RMSE_LIMIT} % at every cardinality >= 1000)")
        print(f"error string: estimated; RMSE {max(r[3] for r in sel):.1f} % (worst), max {max(r[4] for r in sel):.1f} % "
              f"over {a.seeds} seeds")


if __name__ == "__main__":
    main()
