#!/bin/sh
# What does an enricher output cost as a rollup key? On the running stack, over the rows of sanzu.flows
# (e.g. after `LOADTEST_KEEP=1 LOADTEST_ENRICHERS=1 LOADTEST_CARDINALITY=zipf make bench-loadtest`),
# counts the rows a 1h/5m/1m rollup would hold with the core key (the dimensions of 0102) and with
# each candidate column added: uniqExact(key tuple) per bucket, summed. Counts only, not load sensitive.
# A column may become a rollup key if it raises 1h rows per raw row by <= LIMIT percent (default 5).
# Usage: tests/enrichers_rollup_cardinality.sh [column ...]   (default: the candidates below)
#        ENV_FILE (.env), SINCE (a ClickHouse time expression, default 0 = all rows), UNTIL (unix seconds,
#        default now - 120 s: the data set is frozen at that time), TABLE (sanzu.flows), LIMIT (5)
set -eu
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
ENV_FILE=${ENV_FILE:-$ROOT/.env}
PORT=$(sed -n 's/^CLICKHOUSE_HTTP_PORT=//p' "$ENV_FILE" 2>/dev/null | tail -n 1)
export CH_PORT=${PORT:-8123} LIMIT=${LIMIT:-5} SINCE=${SINCE:-0} UNTIL=${UNTIL:-} TABLE=${TABLE:-}
[ $# -gt 0 ] || set -- src_customer_id dst_customer_id exporter_nb_site exporter_nb_role exporter_nb_tenant \
  exporter_nb_name exporter_nb_platform in_if_nb_type out_if_nb_type in_if_nb_speed out_if_nb_speed \
  in_if_nb_name out_if_nb_name src_customer_name dst_customer_name in_if_nb_description in_if_nb_tags
exec python3 -I - "$@" <<'PY'
import os, urllib.request
CORE = """sampling_rate, flow_type, exporter_address, exporter_name, exporter_site, exporter_role,
in_if_index, out_if_index, in_if_name, in_if_description, in_if_boundary,
out_if_name, out_if_description, out_if_boundary, in_if_speed, out_if_speed,
src_as, dst_as, src_country, dst_country, src_net_name, src_net_site, src_net_role, src_net_tenant,
dst_net_name, dst_net_site, dst_net_role, dst_net_tenant,
ip_version, proto, tcp_flags, ip_tos, forwarding_status""".replace("\n", " ")
import sys
port, limit, since = os.environ["CH_PORT"], float(os.environ["LIMIT"]), os.environ["SINCE"]
table = os.environ.get("TABLE") or "sanzu.flows"
def q(sql):
    r = urllib.request.urlopen(f"http://localhost:{port}/", sql.encode(), timeout=900)
    return r.read().decode().strip()
BUCKETS = {"1m": "toStartOfMinute", "5m": "toStartOfFiveMinute", "1h": "toStartOfHour"}
# Freeze the data set: a running loader keeps adding rows between the queries below.
until = os.environ.get("UNTIL") or q("SELECT toUnixTimestamp(now()) - 120")
where = f"time_received < {until}" + (f" AND time_received >= {since}" if since != "0" else "")
raw = int(q(f"SELECT count() FROM {table} WHERE {where}"))
print(f"raw rows: {raw} (time_received < {until})")
def keys(fn, extra):
    cols = CORE + (", " + ", ".join(extra) if extra else "")
    return int(q(f"SELECT sum(c) FROM (SELECT {fn}(time_received) AS b, uniqExact(({cols})) AS c FROM {table} WHERE {where} GROUP BY b)"))
base = {t: keys(fn, []) for t, fn in BUCKETS.items()}
print("core key: " + ", ".join(f"{t} {n} rows ({n/raw*100:.3f} % of raw)" for t, n in base.items()))
print(f"{'column':28} {'distinct':>9} {'1m rows':>10} {'+%':>7} {'5m rows':>10} {'+%':>7} {'1h rows':>10} {'+%':>7}  verdict (1h <= {limit:g} %)")
def row(label, extra):
    d = q(f"SELECT uniqExact(({', '.join(extra)})) FROM {table} WHERE {where}")
    n = {t: keys(fn, extra) for t, fn in BUCKETS.items()}
    inc = {t: (n[t] / base[t] - 1) * 100 for t in n}
    ok = "OK" if inc["1h"] <= limit else "NO"
    print(f"{label:28} {d:>9} " + " ".join(f"{n[t]:>10} {inc[t]:>+6.2f}%" for t in ("1m", "5m", "1h")) + f"  {ok}")
cols = sys.argv[1:]
for c in cols:
    row(c, [c])
row("ALL listed together", cols)
PY
