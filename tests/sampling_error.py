#!/usr/bin/env python3
"""Sampling error (±% at 95 %) on the dashboards: the formula, its simulation and its live check.

  python3 tests/sampling_error.py --static   Monte Carlo with known truth (stdlib only, < 30 s)
                                             + the dashboard JSON contains exactly the formula
                                             (part of `make test`)
  python3 tests/sampling_error.py --live     synthetic rows in sanzu.flows, the new panels' SQL against
                                             flows and every rollup (`make test-sampling-error`, needs `up`)

Model (docs/rollups.md "Sampling error"): every packet is kept independently with probability 1/N.
For a cell (any set of rows r, raw or rollup) with unscaled bytes b_r, packets k_r and rate N_r
(0 counts as 1):
    estimates   P = sum N_r k_r              B = sum N_r b_r
    variances   V_P = sum N_r (N_r - 1) k_r  V_B <= sum N_r (N_r - 1) S b_r   (S = max packet size)
    ±%  =  100 * 1.96 * sqrt(V) / estimate
    n   =  sum of k_r over rows with N_r > 1;  n < N_MIN -> "too few samples"
    all N_r <= 1 and some stored rate is 0 -> "unknown rate";  all N_r <= 1 otherwise -> "unsampled"
    a shown ±% gets " (excl. unknown rate)" when the cell also holds rate-0 rows
"""
import json
import math
import os
import random
import re
import statistics
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DASH = os.path.join(ROOT, "grafana", "dashboards")

N_MIN = 50           # below this many sampled packets in a cell no number is shown
MAX_PACKET = 1522    # S, the default of the hidden dashboard variable max_packet_bytes
Z = 1.96
RUNS = 10000         # seeded runs per scenario

# --------------------------------------------------------------------------------------------
# The SQL, built once here. tests/dashboards_static.py requires every `bytes` / `packets` to sit
# inside the exact scaling expression, so the variances are written with the scaled values:
#   N (N-1) k = (k N) (N-1)       N (N-1) S b = (b N) (N-1) S
NX = "if(sampling_rate = 0, 1, sampling_rate)"
SCB = f"toFloat64(bytes * {NX})"
SCP = f"toFloat64(packets * {NX})"
EST_B = f"sum({SCB})"
EST_P = f"sum({SCP})"
VAR_B = f"sum({SCB} * (toFloat64({NX}) - 1) * ${{max_packet_bytes}})"
VAR_P = f"sum({SCP} * (toFloat64({NX}) - 1))"
N_SAMPLED = f"sumIf({SCP} / toFloat64({NX}), sampling_rate > 1)"
UNSAMPLED = f"max({NX}) <= 1"
# Rate 0 means the rate was unknown, not 1:1. A cell of only rate 0 and 1 rows is not "unsampled"
# (the value may be under-counted by the real N); a shown ±% leaves the rate-0 rows out.
HAS_UNKNOWN = "min(sampling_rate) = 0"
EXCL = " (excl. unknown rate)"
PCT_B = f"100 * {Z} * sqrt({VAR_B}) / {EST_B}"
PCT_P = f"100 * {Z} * sqrt({VAR_P}) / {EST_P}"


def sig2(x):
    return f"round({x}, 1 - toInt32(floor(log10({x}))))"


def cell_text(pct):
    """Display string of a table or stat cell."""
    return (f"multiIf(count() = 0, '', {UNSAMPLED} AND {HAS_UNKNOWN}, 'unknown rate', {UNSAMPLED}, 'unsampled', "
            f"{N_SAMPLED} < {N_MIN}, 'too few samples', "
            f"concat('±', toString({sig2(pct)}), ' %', if({HAS_UNKNOWN}, '{EXCL}', '')))")


def cell_num(pct):
    """Number for a time series: NULL (a gap) when unknown rate, unsampled or too few samples."""
    return f"multiIf({UNSAMPLED}, NULL, {N_SAMPLED} < {N_MIN}, NULL, {sig2(pct)})"


COL_B = "±% bytes (95%)"
COL_P = "±% packets (95%)"
TEXT_B = f"{cell_text(PCT_B)} AS `{COL_B}`"
TEXT_P = f"{cell_text(PCT_P)} AS `{COL_P}`"
NUM_B = f"{cell_num(PCT_B)} AS `{COL_B}`"
NUM_P = f"{cell_num(PCT_P)} AS `{COL_P}`"
STAT_B = f"{cell_text(PCT_B)} AS bytes_error"
STAT_P = f"{cell_text(PCT_P)} AS packets_error"


# --------------------------------------------------------------------------------------------
# The same formula in Python.
def cell_error(rows, s=MAX_PACKET):
    """rows: (bytes, packets, sampling_rate). Returns (pct_bytes, pct_packets, state), state is
    'unknown rate', 'unsampled', 'too few samples', 'ok' or 'ok excl' (shown, but the cell also holds
    rate-0 rows; the percentages are None unless 'ok' or 'ok excl')."""
    unknown = any(n == 0 for _, _, n in rows)
    rows = [(b, k, max(n, 1)) for b, k, n in rows]
    if not rows:
        return None, None, "empty"
    if all(n <= 1 for _, _, n in rows):
        return None, None, "unknown rate" if unknown else "unsampled"
    n_samp = sum(k for _, k, n in rows if n > 1)
    if n_samp < N_MIN:
        return None, None, "too few samples"
    est_b = sum(n * b for b, _, n in rows)
    est_p = sum(n * k for _, k, n in rows)
    var_b = sum(n * (n - 1) * s * b for b, _, n in rows)
    var_p = sum(n * (n - 1) * k for _, k, n in rows)
    return 100 * Z * math.sqrt(var_b) / est_b, 100 * Z * math.sqrt(var_p) / est_p, "ok excl" if unknown else "ok"


def decimals2(x):
    """Decimals that keep 2 significant digits of x."""
    return 1 - math.floor(math.log10(x))


def sig2_text(x):
    return f"±{round(x, decimals2(x)):g} %"


# --------------------------------------------------------------------------------------------
# Monte Carlo with known truth.
MIXES = {  # packet size -> relative number of packets
    "all 1500": [(1500, 1)],
    "bimodal 40/1500": [(40, 1), (1500, 1)],
    "IMIX": [(40, 7), (576, 4), (1500, 1)],
    "DNS-like 60-300": [(s, 1) for s in range(60, 301, 20)],
    "uniform 40-1500": [(s, 1) for s in range(40, 1501, 100)],
}
RATE_SETS = {"1:10": [10], "1:100": [100], "1:1000": [1000], "1:4096": [4096],
             "1:100 + 1:1000": [100, 1000]}
N_EXPECTED = [75, 100, 150, 1000, 100000]  # expected sampled packets n per cell


def population(mix, total):
    w = sum(c for _, c in mix)
    return [(s, max(1, round(total * c / w))) for s, c in mix]


def scenario(rates, mix, n_exp):
    """[(N, [(size, count)])]: a cell with n_exp expected sampled packets, split evenly over rates."""
    return [(n, population(mix, n_exp / len(rates) * n)) for n in rates]


def simulate(sc, runs, seed, n_min=N_MIN):
    """Coverage of the stated 95 % intervals over `runs` seeded runs (those with n >= n_min).
    Per size class the sampled count is Binomial(count, 1/N): exactly Bernoulli sampling."""
    rnd = random.Random(seed)
    true_p = sum(c for _, cl in sc for _, c in cl)
    true_b = sum(c * s for _, cl in sc for s, c in cl)
    # exact 95 % half-width of the bytes estimate: sqrt(sum_N (N-1) * sum_population s^2)
    sd_b = math.sqrt(sum((n - 1) * sum(c * s * s for s, c in cl) for n, cl in sc))
    shown = cov_p = cov_b = 0
    ratios = []
    for _ in range(runs):
        est_p = est_b = var_p = var_b = n_samp = 0
        for n, cl in sc:
            for s, c in cl:
                k = rnd.binomialvariate(c, 1 / n)
                est_p += n * k
                est_b += n * k * s
                var_p += n * (n - 1) * k
                var_b += n * (n - 1) * MAX_PACKET * k * s
                n_samp += k
        if n_samp < n_min:
            continue
        shown += 1
        cov_p += abs(est_p - true_p) <= Z * math.sqrt(var_p)
        cov_b += abs(est_b - true_b) <= Z * math.sqrt(var_b)
        ratios.append(math.sqrt(var_b) / sd_b)
    return shown, cov_p / max(shown, 1), cov_b / max(shown, 1), statistics.median(ratios) if ratios else float("nan")


def monte_carlo(errs, out=print):
    out(f"Monte Carlo: {RUNS} seeded runs per scenario, S = {MAX_PACKET}, n_min = {N_MIN}")
    out(f"{'rates':<15} {'size mix':<16} {'n':>7} {'shown':>6} {'cov packets':>11} {'cov bytes':>10} "
        f"{'stated/true bytes':>18}")
    se = math.sqrt(0.95 * 0.05 / RUNS)
    worst_p, worst_b = (1, None), (1, None)
    for rname, rates in RATE_SETS.items():
        for mname, mix in MIXES.items():
            for n_exp in N_EXPECTED:
                sc = scenario(rates, mix, n_exp)
                shown, cp, cb, ratio = simulate(sc, RUNS, f"{rname}|{mname}|{n_exp}")
                out(f"{rname:<15} {mname:<16} {n_exp:>7} {shown:>6} {cp:>11.3f} {cb:>10.3f} {ratio:>18.2f}")
                tag = f"{rname}, {mname}, n={n_exp}"
                if not 0.93 <= cp <= 0.97:
                    errs.append(f"packets coverage {cp:.3f} outside [0.93, 0.97] ({tag})")
                # Bytes must cover about 95 %. Where every packet has the same size the bytes interval is
                # the packets interval (+1.5 % for S), whose coverage wobbles between 0.94 and 0.96 with
                # the Poisson lattice at a given n, so the floor is 0.94, not 0.95.
                if cb < 0.94:
                    errs.append(f"bytes coverage {cb:.3f} < 0.94 ({tag})")
                if cb < worst_b[0]:
                    worst_b = (cb, tag)
                if cp < worst_p[0]:
                    worst_p = (cp, tag)
    out(f"lowest packets coverage {worst_p[0]:.3f} ({worst_p[1]}); lowest bytes coverage "
        f"{worst_b[0]:.3f} ({worst_b[1]}); 3 SE of one coverage figure = {3 * se:.3f}")
    # Informational: a cell whose expected n is at or below n_min only shows when the draw was
    # lucky, which biases the shown cells (the stated interval is then too narrow).
    out("selection effect near n_min (1:1000, packets coverage of the cells that are shown; not asserted):")
    row = []
    for n_exp in (25, 35, 40, 50, 75, 100):
        shown, cp, _, _ = simulate(scenario([1000], MIXES["all 1500"], n_exp), RUNS, f"edge|{n_exp}")
        row.append(f"n={n_exp}: " + (f"{cp:.3f}" if shown else "-") + f" ({shown / RUNS:.0%} shown)")
    out("  " + "   ".join(row))


# --------------------------------------------------------------------------------------------
# Deterministic 1-in-N sampling (keep every Nth packet of the aggregate stream, random phase).
SYS_RUNS = 3000
SYS_MIXES = ("IMIX", "bimodal 40/1500")


def simulate_systematic(n_rate, share, mix, n_exp, runs, seed):
    """The cell is a fraction `share` of the exporter's aggregate stream, randomly interleaved
    with other traffic. The sampler keeps M = n_exp / share fixed positions out of A = M * N.
    Each kept position belongs to the cell with probability `share` (independent positions: the
    hypergeometric draw of a fixed-size cell has a slightly smaller variance, (A-M)/(A-1) ~ 1,
    so this is the same within 1/N), so the kept cell packets of size class i are
    Binomial(M, share * w_i). Truth: the cell holds share * A packets in the mix's proportions.
    Returns (coverage packets, coverage bytes) over the runs shown (n >= N_MIN)."""
    rnd = random.Random(seed)
    m = round(n_exp / share)
    wsum = sum(c for _, c in mix)
    true_p = share * m * n_rate
    true_b = true_p * sum(sz * c for sz, c in mix) / wsum
    shown = cp = cb = 0
    for _ in range(runs):
        ep = eb = vp = vb = n = 0
        for sz, c in mix:
            k = rnd.binomialvariate(m, share * c / wsum)
            ep += n_rate * k
            eb += n_rate * k * sz
            vp += n_rate * (n_rate - 1) * k
            vb += n_rate * (n_rate - 1) * MAX_PACKET * k * sz
            n += k
        if n < N_MIN:
            continue
        shown += 1
        cp += abs(ep - true_p) <= Z * math.sqrt(vp)
        cb += abs(eb - true_b) <= Z * math.sqrt(vb)
    return shown, cp / max(shown, 1), cb / max(shown, 1)


def periodic_case(n_rate, cell_packets, runs, seed):
    """Adversarial: the cell sends exactly one packet every N packets of the aggregate stream, so
    all its packets sit on one residue class mod N; the sampler's phase is uniform. Either the
    phase hits that residue (all `cell_packets` are kept: estimate N times the truth) or it does
    not (none are kept: estimate 0). Returns (share of runs with a number shown, packets coverage
    over all runs, estimate/truth when kept)."""
    rnd = random.Random(seed)
    shown = covered = 0
    for _ in range(runs):
        k = cell_packets if rnd.randrange(n_rate) == 0 else 0
        if k >= N_MIN:
            shown += 1
        # the same formula, if it were shown
        est, var = n_rate * k, n_rate * (n_rate - 1) * k
        covered += abs(est - cell_packets) <= Z * math.sqrt(var)
    return shown / runs, covered / runs, n_rate


def systematic(errs, out=print):
    out(f"Deterministic 1-in-N (every Nth packet, random phase, cell randomly interleaved), "
        f"{SYS_RUNS} seeded runs, same formula")
    out(f"{'N':>5} {'cell share':>10} {'size mix':<16} {'n':>6} {'shown':>6} {'cov packets':>11} {'cov bytes':>10}")
    for n_rate in (100, 1000):
        for share in (0.01, 0.2):
            for mname in SYS_MIXES:
                for n_exp in (100, 1000):
                    shown, cp, cb = simulate_systematic(n_rate, share, MIXES[mname], n_exp, SYS_RUNS,
                                                        f"sys|{n_rate}|{share}|{mname}|{n_exp}")
                    out(f"{n_rate:>5} {share:>10.0%} {mname:<16} {n_exp:>6} {shown:>6} {cp:>11.3f} {cb:>10.3f}")
                    if cp < 0.94 or cb < 0.94:
                        errs.append(f"systematic sampling coverage {cp:.3f}/{cb:.3f} < 0.94 "
                                    f"(N={n_rate}, share={share}, {mname}, n={n_exp})")
    out("Adversarial periodic cell (one packet every N aggregate packets, phase-locked; not asserted):")
    out(f"{'N':>5} {'cell packets':>12} {'number shown':>13} {'coverage':>9} {'estimate when kept / truth':>27}")
    for n_rate in (100, 1000):
        for cells in (200, 2000):
            sh, cov, ratio = periodic_case(n_rate, cells, 20000, f"periodic|{n_rate}|{cells}")
            out(f"{n_rate:>5} {cells:>12} {sh:>13.4f} {cov:>9.4f} {ratio:>27}")


# --------------------------------------------------------------------------------------------
# Dashboard JSON contains exactly the formula.
def load(name):
    with open(os.path.join(DASH, name)) as f:
        return json.load(f)


def panels(d):
    for p in d.get("panels", []):
        yield p
        yield from p.get("panels", []) or []


def sql_of(p):
    return " ".join(p["targets"][0]["rawSql"].split())


def check_dashboards(errs):
    def need(where, sql, *frags):
        for f in frags:
            if " ".join(f.split()) not in sql:
                errs.append(f"{where}: SQL lacks the formula fragment {f[:90]}...")

    for fname in ("top-talkers.json", "traffic-overview.json"):
        d = load(fname)
        v = {x["name"]: x for x in d["templating"]["list"]}.get("max_packet_bytes")
        if not v or v.get("type") != "constant" or v.get("hide") != 2 or str(v.get("query")) != str(MAX_PACKET):
            errs.append(f"{fname}: needs a hidden constant variable max_packet_bytes = {MAX_PACKET}")
    tt = load("top-talkers.json")
    tables = [p for p in panels(tt) if p.get("type") == "table"]
    if len(tables) != 3:
        errs.append(f"top-talkers.json: expected 3 table panels, found {len(tables)}")
    for p in tables:
        sql = sql_of(p)
        need(f"top-talkers {p['title']!r}", sql, TEXT_B, TEXT_P)
        cols = re.findall(r"AS `([^`]+)`", sql)
        want = [c for c in cols if c in ("bits/s", COL_B, "packets/s", COL_P)]
        if want != ["bits/s", COL_B, "packets/s", COL_P]:
            errs.append(f"top-talkers {p['title']!r}: columns bits/s, ±% bytes, packets/s, ±% packets "
                        f"must come in this order, got {want}")
    for p in panels(tt):
        if p.get("type") in ("timeseries", "bargauge") and "95" not in p.get("description", ""):
            errs.append(f"top-talkers {p['title']!r}: description must point at the ±% (95%) columns")

    ov = load("traffic-overview.json")
    by = {p["title"].split(" (")[0].split(" ·")[0]: p for p in panels(ov)}
    for title, frags in (("Total traffic error", (STAT_B,)), ("Total packets error", (STAT_P,)),
                         ("Sampling error by exporter", (TEXT_B, TEXT_P)),
                         ("Sampling error per bucket", (NUM_B, NUM_P))):
        p = by.get(title)
        if p is None:
            errs.append(f"traffic-overview.json: no panel {title!r}")
            continue
        need(f"overview {title!r}", sql_of(p), *frags)
    ids = [p["id"] for p in panels(ov)]
    if len(ids) != len(set(ids)):
        errs.append("traffic-overview.json: duplicate panel ids")


# --------------------------------------------------------------------------------------------
def display_states(errs):
    """Rate 0 is an unknown rate, never 'unsampled'; a shown ±% over rate-0 rows is marked."""
    for name, rows, want in (
            ("rate 0 + rate 1", [(1000, 2, 1), (500, 1, 0)], "unknown rate"),
            ("rate 0 only", [(500, 1, 0)], "unknown rate"),
            ("rate 1 only", [(1000, 2, 1), (500, 1, 1)], "unsampled"),
            ("rate 0 + sampled", [(60000, 50, 100), (4000, 3, 0)], "ok excl"),
            ("sampled only", [(60000, 50, 100), (5000, 4, 1)], "ok"),
            ("rate 0 + few sampled", [(60000, 49, 100), (4000, 3, 0)], "too few samples")):
        got = cell_error(rows)[2]
        if got != want:
            errs.append(f"display state for {name}: {got!r}, want {want!r}")
    for frag in (f"{UNSAMPLED} AND {HAS_UNKNOWN}, 'unknown rate', {UNSAMPLED}, 'unsampled'",
                 f"if({HAS_UNKNOWN}, '{EXCL}', '')"):
        if frag not in cell_text(PCT_P):
            errs.append(f"cell text lacks {frag[:60]}...")


def static():
    errs = []
    t0 = time.time()
    display_states(errs)
    monte_carlo(errs)
    systematic(errs)
    check_dashboards(errs)
    print(f"static check took {time.time() - t0:.1f} s")
    for e in errs:
        print("sampling_error: FAIL: " + e, file=sys.stderr)
    if not errs:
        print("sampling_error --static: ok")
    return 1 if errs else 0


# --------------------------------------------------------------------------------------------
# Live: synthetic rows through flows and every rollup.
RES = {"flows": 60, "flows_1m": 60, "flows_5m": 300, "flows_1h": 3600}

# exporter case -> [(minute in the hour, bytes, packets, sampling_rate)]; src_country T<i>
CASES = {
    "mixed": [(10, 60000, 50, 100), (10, 30000, 25, 100), (11, 900000, 600, 1000),
              (12, 4000, 3, 0), (12, 5000, 4, 1), (13, 12000, 8, 1000)],
    "unknown": [(10, 1000, 2, 1), (10, 500, 1, 0)],            # rate 0 among 1:1 rows: not "unsampled"
    "unsampled": [(10, 1000, 2, 1), (10, 500, 1, 1)],
    "few": [(10, 30000, 30, 1000), (11, 9000, 19, 500)],      # n = 49: one short
    "edge": [(10, 45000, 50, 200)],                            # n = 50: shown
}


def live():
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import dashboards as lv
    import dashboards_boundary as bd
    errs = []
    status, _ = lv.http(lv.GRAFANA + "/api/health", auth=False)
    if status != 200:
        print(f"sampling_error: FAIL: Grafana not answering on {lv.GRAFANA}", file=sys.stderr)
        return 1
    if not lv.wait_provisioned(["sanzu-overview", "sanzu-top-talkers"], errs):
        print("sampling_error: FAIL: " + "; ".join(errs), file=sys.stderr)
        return 1
    tag = random.randrange(1, 0xffff)
    marker = f"TEST-SAMPLING-{int(time.time())}-{os.getpid()}"
    h0 = (int(time.time()) // 3600 - 49) * 3600  # a whole hour ~2 days ago: table = flows
    frm, to = h0, h0 + 3600
    addr = {}
    rows = []
    for i, (name, spec) in enumerate(CASES.items()):
        addr[name] = lv.ch(f"SELECT toString(toIPv6('2001:db8:5a:{tag:x}::{i + 1:x}'))")
        for j, (minute, nbytes, npk, rate) in enumerate(spec):
            t = h0 + minute * 60 + 5 + j
            rows.append({"time_received": t, "time_flow_start": t - 5, "time_flow_end": t,
                         "sampling_rate": rate, "flow_type": marker, "exporter_address": addr[name],
                         "in_if_index": 1, "out_if_index": 2, "in_if_boundary": "external",
                         "out_if_boundary": "internal", "src_country": f"T{i + 1}",
                         "src_addr": f"::ffff:198.51.100.{j + 1}", "dst_addr": "::ffff:203.0.113.1",
                         "src_port": 40000 + j, "dst_port": 443, "ip_version": 4, "proto": 6,
                         "bytes": nbytes, "packets": npk})
    try:
        bd.ch_insert(rows)
        live_checks(lv, bd, addr, marker, frm, to, h0, errs)
    except (RuntimeError, OSError, ValueError, KeyError) as e:
        errs.append(str(e))
    finally:
        for t in ("flows_local", "flows_1m_local", "flows_5m_local", "flows_1h_local"):
            try:
                lv.ch(f"ALTER TABLE sanzu.{t} DELETE WHERE flow_type = '{marker}'")
            except (RuntimeError, OSError):
                pass
        for t in ("flows_distinct_5m_local", "flows_distinct_1h_local"):  # no flow_type there
            try:
                lv.ch(f"ALTER TABLE sanzu.{t} DELETE WHERE toString(exporter_address) IN ({', '.join(map(repr, addr.values()))})")
            except (RuntimeError, OSError):
                pass
    for e in errs:
        print("sampling_error: FAIL: " + e, file=sys.stderr)
    if not errs:
        print("sampling_error --live: ok")
    return 1 if errs else 0


def expected(name):
    """(bytes text, packets text) the panels must show for one exporter case."""
    pb, pp, state = cell_error([(b, k, n) for _, b, k, n in CASES[name]])
    if state.startswith("ok"):
        suffix = EXCL if state == "ok excl" else ""
        return sig2_text(pb) + suffix, sig2_text(pp) + suffix
    return state, state


def live_checks(lv, bd, addr, marker, frm, to, h0, errs):
    ov, tt = bd.dashboard("sanzu-overview"), bd.dashboard("sanzu-top-talkers")

    def setup(d, table):
        variables = {v["name"]: v for v in d["templating"]["list"]}
        vals = {n: lv.default_value(v) for n, v in variables.items() if v.get("type") != "query"}
        vals["table"] = table
        for name in ("res", "flow_count_expr"):
            err, frames = lv.ds_query(lv.substitute(lv.var_sql(variables[name]), vals, {}), frm, to)
            if err:
                raise RuntimeError(f"{d['uid']}: variable {name}: {err}")
            vals[name] = str(lv.first_value(frames))
        return vals, variables

    def run(p, vals, variables, exporters, fmt=1):
        filters = {n: exporters if n == "exporter" else v.get("allValue")
                   for n, v in variables.items() if v.get("type") == "query" and n not in lv.HIDDEN}
        sql = lv.substitute(p["targets"][0]["rawSql"], vals, filters)
        err, frames = lv.ds_query(sql, frm, to, fmt)
        if err:
            raise RuntimeError(f"panel {p['title']!r} on {vals['table']}: {err}")
        return bd.frame_columns(frames)

    def label(a):
        return re.sub(r"^::ffff:", "", a)

    for table in ("flows", "flows_1m", "flows_5m", "flows_1h"):
        # The formula itself, unrounded, against Python (relative difference < 1e-6).
        for name, a in addr.items():
            rows_ = [(b, k, max(n, 1)) for _, b, k, n in CASES[name]]
            sql = (f"SELECT {PCT_B.replace('${max_packet_bytes}', str(MAX_PACKET))}, "
                   f"{PCT_P.replace('${max_packet_bytes}', str(MAX_PACKET))} FROM sanzu.{table} "
                   f"WHERE flow_type = '{marker}' AND exporter_address = '{a}' "
                   f"AND time_received >= {frm} AND time_received < {to} FORMAT TSV")
            got = [float(x) for x in lv.ch(sql).split()]
            # the unrounded formula, whether or not the display rule hides it
            vb = sum(n * (n - 1) * MAX_PACKET * b for b, _, n in rows_)
            eb = sum(n * b for b, _, n in rows_)
            vp = sum(n * (n - 1) * k for _, k, n in rows_)
            ep = sum(n * k for _, k, n in rows_)
            want = [100 * Z * math.sqrt(vb) / eb, 100 * Z * math.sqrt(vp) / ep]
            if not all(abs(g - w) <= 1e-6 * w for g, w in zip(got, want)):
                errs.append(f"{table} {name}: formula gives {got}, Python {want}")

        # Panels (displayed values, 2 significant digits, special texts).
        vals, variables = setup(ov, table)
        if vals["res"] != str(RES[table]):
            errs.append(f"{table}: res {vals['res']}, want {RES[table]}")
        every = list(addr.values())
        for name, a in addr.items():
            wb, wp = expected(name)
            for title, col, want in (("Total traffic error", "bytes_error", wb),
                                     ("Total packets error", "packets_error", wp)):
                p = next(x for x in lv.walk_panels(ov["panels"]) if x["title"].startswith(title))
                got = (next(iter(run(p, vals, variables, [a]).values()), [None]))[0]
                if got != want:
                    errs.append(f"{table} stat {title!r} for {name}: {got!r}, want {want!r}")
        p = next(x for x in lv.walk_panels(ov["panels"]) if x["title"].startswith("Sampling error by exporter"))
        cols = run(p, vals, variables, every)
        by_exp = {e: (b, k) for e, b, k in zip(cols.get("exporter") or [], cols.get(COL_B) or [],
                                               cols.get(COL_P) or [])}
        for name, a in addr.items():
            if by_exp.get(label(a)) != expected(name):
                errs.append(f"{table} exporter table for {name}: {by_exp.get(label(a))}, want {expected(name)}")
        # Top talkers: countries table, one country per case.
        vt, vart = setup(tt, table)
        p = next(x for x in lv.walk_panels(tt["panels"]) if x["title"].startswith("Top ${direction} countries"))
        cols = run(p, vt, vart, every)
        by_c = {c: (b, k) for c, b, k in zip(cols.get("country") or [], cols.get(COL_B) or [],
                                             cols.get(COL_P) or [])}
        for i, name in enumerate(addr):
            if by_c.get(f"T{i + 1}") != expected(name):
                errs.append(f"{table} top countries T{i + 1} ({name}): {by_c.get(f'T{i + 1}')}, want {expected(name)}")
        # Time series: per bucket numbers (NULL when unsampled or too few) for the "mixed" case.
        p = next(x for x in lv.walk_panels(ov["panels"]) if x["title"].startswith("Sampling error per bucket"))
        sql = lv.substitute(p["targets"][0]["rawSql"], vals,
                            {n: (addr["mixed"] and [addr["mixed"]]) if n == "exporter" else v.get("allValue")
                             for n, v in variables.items() if v.get("type") == "query" and n not in lv.HIDDEN})
        body = lv.ds_query(sql, frm, to, 0)
        if body[0]:
            errs.append(f"{table} per-bucket panel: {body[0]}")
        else:
            cols = bd.frame_columns(body[1])
            got = {int(t) // 1000: (b, k) for t, b, k in zip(cols.get("time") or [], cols.get(COL_B) or [],
                                                             cols.get(COL_P) or [])}
            width = RES[table]
            groups = {}
            for minute, b, k, n in CASES["mixed"]:
                groups.setdefault((h0 + minute * 60) // width * width, []).append((b, k, n))
            for t0, rws in groups.items():
                pb, pp, st = cell_error(rws)
                want = (round(pb, decimals2(pb)), round(pp, decimals2(pp))) if st.startswith("ok") else (None, None)
                g = got.get(t0)
                ok = g is not None and all(
                    (w is None and x is None) or (w is not None and x is not None and abs(x - w) <= 1e-6 * max(w, 1e-12))
                    for x, w in zip(g, want))
                if not ok:
                    errs.append(f"{table} per-bucket at +{t0 - h0}: {g}, want {want}")


if __name__ == "__main__":
    if "--static" in sys.argv[1:]:
        sys.exit(static())
    if "--live" in sys.argv[1:]:
        sys.exit(live())
    print(__doc__)
    sys.exit(2)
