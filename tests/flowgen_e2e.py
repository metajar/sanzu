#!/usr/bin/env python3
"""Live check of the demo exporters (service `flowgen`; run after `make up`,
`make test-flowgen` does both).

For each exporter of generator/flowgen.py (sFlow 192.0.2.1/2, NetFlow v9 192.0.2.3, IPFIX
192.0.2.4), rows received after the test started must show up in sanzu.flows within TIMEOUT
seconds, at least MIN_ROWS of them in both directions, and every one of them must have:
  - that exporter_address and flow_type, and the exporter's sampling_rate (192.0.2.3/4 have
    none in the inventory, so it comes from their options data);
  - in/out ifIndex 1 and 2, and the inventory's exporter name, interface names and boundaries;
  - flow start <= end, both within 5 min of time_received;
  - on the own-network side a prefix name, on the internet side a country and an AS;
  - no exporter, interface or sampling flag in enrich_missing.
Names and boundaries are read from connect/data/{exporters,interfaces}.csv.

Quiet on success; prints the problems and exits 1 otherwise. Ports come from .env.
Env: ENV_FILE (./.env), TIMEOUT (180), MIN_ROWS (16).
"""
import csv
import os
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXPORTERS = [  # address, flow_type, sampling rate
    ("192.0.2.1", "SFLOW_5", 1000),
    ("192.0.2.2", "SFLOW_5", 512),
    ("192.0.2.3", "NETFLOW_V9", 100),
    ("192.0.2.4", "IPFIX", 2000),
]


def env(name, default):
    path = os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))
    val = ""
    try:
        with open(path) as f:
            for line in f:
                if line.startswith(name + "="):
                    val = line.split("=", 1)[1].strip()
    except OSError:
        pass
    return val or default


CLICKHOUSE = f"http://localhost:{env('CLICKHOUSE_HTTP_PORT', '8123')}/"


def ch(sql):
    try:
        with urllib.request.urlopen(urllib.request.Request(CLICKHOUSE, data=sql.encode()), timeout=60) as r:
            return r.read().decode().strip()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"ClickHouse: {e.read().decode().strip()}") from e


def inventory(name):
    with open(os.path.join(ROOT, "connect", "data", name), newline="") as f:
        return list(csv.DictReader(line for line in f if not line.startswith("#")))


def checks(addr, flow_type, rate):
    """name -> SQL condition every row of this exporter must satisfy."""
    name = next(r["name"] for r in inventory("exporters.csv") if r["address"] == addr)
    ifs = {r["if_index"]: r for r in inventory("interfaces.csv") if r["exporter_address"] == addr}
    ext, inner = ifs["1"], ifs["2"]
    out = {
        "flow_type": f"flow_type = '{flow_type}'",
        "sampling_rate": f"sampling_rate = {rate}",
        "exporter_name": f"exporter_name = '{name}'",
        "ifIndex": "(in_if_index, out_if_index) IN ((1, 2), (2, 1))",
        "flow times": "time_flow_start <= time_flow_end"
                      " AND abs(toInt64(time_flow_start) - toInt64(time_received)) <= 300"
                      " AND abs(toInt64(time_flow_end) - toInt64(time_received)) <= 300",
        "enrich_missing": "NOT hasAny(enrich_missing, ['exporter', 'interface', 'sampling'])",
        # ifIndex 1 in = internet -> own; out = own -> internet
        "prefix enrichment": "if(in_if_index = 1, dst_net_name, src_net_name) != ''",
        "GeoIP enrichment": "if(in_if_index = 1, src_country != '' AND src_as != 0,"
                            " dst_country != '' AND dst_as != 0)",
    }
    for side in ("in", "out"):
        e = f"{side}_if_index = 1"
        out[f"{side} interface"] = (
            f"{side}_if_name = if({e}, '{ext['name']}', '{inner['name']}')"
            f" AND {side}_if_boundary = if({e}, '{ext['boundary']}', '{inner['boundary']}')")
    return out


def look(addr, conds, since):
    """(rows, rows inbound on ifIndex 1, {check: violating rows})."""
    cols = ["count()", "countIf(in_if_index = 1)"] + [f"countIf(NOT ({c}))" for c in conds.values()]
    vals = [int(v) for v in ch(
        f"SELECT {', '.join(cols)} FROM sanzu.flows WHERE exporter_address = toIPv6('::ffff:{addr}')"
        f" AND time_received >= toDateTime({since}) FORMAT TSV").split("\t")]
    return vals[0], vals[1], {k: v for k, v in zip(conds, vals[2:]) if v}


def main():
    timeout = int(os.environ.get("TIMEOUT", "180"))
    min_rows = int(os.environ.get("MIN_ROWS", "16"))
    since = int(time.time())
    deadline = time.time() + timeout
    pending = {e[0]: checks(*e) for e in EXPORTERS}
    status, errs = {}, []
    while pending:
        for addr, conds in list(pending.items()):
            try:
                rows, inbound, bad = look(addr, conds, since)
            except (RuntimeError, OSError, ValueError) as e:
                status[addr] = str(e)
                continue
            status[addr] = f"{rows} rows ({inbound} inbound) in {timeout}s, want >= {min_rows} in both directions"
            if bad:  # a wrong row stays wrong: report now
                errs.append(f"{addr}: rows failing, of {rows}: " + ", ".join(f"{k}: {v}" for k, v in bad.items()))
                del pending[addr]
            elif rows >= min_rows and 0 < inbound < rows:
                del pending[addr]
        if not pending or time.time() > deadline:
            break
        time.sleep(3)
    errs += [f"{addr}: {status.get(addr, 'not checked')}" for addr in pending]
    if errs:
        print("flowgen_e2e: FAIL:\n  " + "\n  ".join(errs), file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
