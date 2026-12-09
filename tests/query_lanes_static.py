#!/usr/bin/env python3
"""Query lanes and dashboard query cache, no stack (make test; docs/benchmarks/query-lanes.md).

Checks the Docker ClickHouse users file (profiles, constraints, users, grants), the server's
query_cache section, the two Grafana datasources, the Docker env they expand and which
datasource each dashboard uses. Quiet on success; one line per problem and exit 1 otherwise.
The running behaviour is checked by tests/query_cache.py.
"""
import glob
import json
import os
import re
import sys
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
USERS = "clickhouse/config/server/users.d/sanzu-users.xml"
SERVER = "clickhouse/config/server/config.d/sanzu.xml"
DATASOURCES = "grafana/provisioning/datasources/clickhouse.yaml"
COMPOSE = "deploy/docker/grafana.yaml"
DS_TYPE = "grafana-clickhouse-datasource"
RAW = "raw-flows.json"

# Exact settings per profile. A constraint is (min, max); "readonly" means it cannot change.
PROFILES = {
    "grafana": ({
        "readonly": "2", "max_execution_time": "120", "max_memory_usage": "1000000000", "priority": "1",
        "use_query_cache": "1", "query_cache_ttl": "60",
        "query_cache_nondeterministic_function_handling": "save",
        "query_cache_system_table_handling": "ignore", "query_cache_share_between_users": "0",
    }, {
        "max_execution_time": ("1", "120"), "max_memory_usage": ("1", "1000000000"),
        "query_cache_ttl": (None, "60"), "query_cache_share_between_users": "readonly",
    }),
    "forensics": ({
        "readonly": "2", "max_execution_time": "600", "max_memory_usage": "800000000",
        "max_memory_usage_for_user": "1200000000",
        "max_bytes_before_external_group_by": "400000000", "max_bytes_before_external_sort": "400000000",
        "max_threads": "4", "priority": "10", "max_concurrent_queries_for_user": "4", "use_query_cache": "0",
    }, {
        "max_execution_time": ("1", "600"), "max_memory_usage": ("1", "800000000"),
        "max_memory_usage_for_user": ("1", "1200000000"), "max_threads": ("1", "4"),
        "priority": ("10", None), "max_concurrent_queries_for_user": ("1", "4"),
        "query_cache_ttl": (None, "60"), "query_cache_share_between_users": "readonly",
    }),
}
USERS_WANT = {"grafana": ("grafana", "grafana"), "grafana_forensics": ("grafana_forensics", "forensics")}
QUERY_CACHE = {"max_size_in_bytes": "134217728", "max_entries": "1024",
               "max_entry_size_in_bytes": "8388608", "max_entry_size_in_rows": "1000000"}

errs = []


def read(rel):
    with open(os.path.join(ROOT, rel)) as f:
        return f.read()


def text(node):
    return (node.text or "").strip()


def check_users():
    root = ET.fromstring(read(USERS))
    for name, (settings, constraints) in PROFILES.items():
        p = root.find(f"profiles/{name}")
        if p is None:
            errs.append(f"{USERS}: no profile {name}")
            continue
        got = {c.tag: text(c) for c in p if c.tag != "constraints"}
        if got != settings:
            diff = {k: (got.get(k), settings.get(k)) for k in set(got) | set(settings) if got.get(k) != settings.get(k)}
            errs.append(f"{USERS}: profile {name} (got, want): {diff}")
        got_c = {}
        for c in p.findall("constraints/*"):
            if c.find("readonly") is not None or c.find("const") is not None:
                got_c[c.tag] = "readonly"
            else:
                got_c[c.tag] = tuple(None if c.find(k) is None else text(c.find(k)) for k in ("min", "max"))
        if got_c != constraints:
            diff = {k: (got_c.get(k), constraints.get(k))
                    for k in set(got_c) | set(constraints) if got_c.get(k) != constraints.get(k)}
            errs.append(f"{USERS}: profile {name} constraints (got, want): {diff}")
    for user, (password, profile) in USERS_WANT.items():
        u = root.find(f"users/{user}")
        if u is None:
            errs.append(f"{USERS}: no user {user}")
            continue
        got = (u.findtext("password"), u.findtext("profile"))
        if got != (password, profile):
            errs.append(f"{USERS}: user {user}: (password, profile) {got}, want {(password, profile)}")
        grants = [text(q) for q in u.findall("grants/query")]
        if grants != ["GRANT SELECT ON sanzu.*"]:
            errs.append(f"{USERS}: user {user}: grants {grants}, want only SELECT ON sanzu.*")
        if u.find("access_management") is not None:
            errs.append(f"{USERS}: user {user} must not have access_management")


def check_server():
    root = ET.fromstring(read(SERVER))
    qc = root.find("query_cache")
    got = {} if qc is None else {c.tag: text(c) for c in qc}
    if got != QUERY_CACHE:
        errs.append(f"{SERVER}: query_cache {got}, want {QUERY_CACHE}")


def datasources():
    """uid -> {key: value} of every scalar in each list entry of the datasources file."""
    out = {}
    for block in re.split(r"(?m)^  - (?=name:)", read(DATASOURCES))[1:]:
        kv = dict(re.findall(r"(?m)^\s*(\w+):[ \t]*([^#\n]*?)[ \t]*$", block))
        out[kv.get("uid", "")] = kv
    return out


def check_datasources():
    ds = datasources()
    if sorted(ds) != ["clickhouse", "clickhouse-forensics"]:
        errs.append(f"{DATASOURCES}: uids {sorted(ds)}, want clickhouse and clickhouse-forensics")
        return
    want = {
        "clickhouse": {"name": "ClickHouse", "isDefault": "true", "username": "$SANZU_CLICKHOUSE_USER",
                       "password": "$SANZU_CLICKHOUSE_PASSWORD"},
        "clickhouse-forensics": {"name": "ClickHouse (forensics)", "isDefault": "false",
                                 "username": "$SANZU_CLICKHOUSE_FORENSICS_USER",
                                 "password": "$SANZU_CLICKHOUSE_FORENSICS_PASSWORD"},
    }
    for uid, w in want.items():
        for k, v in w.items():
            if ds[uid].get(k) != v:
                errs.append(f"{DATASOURCES}: {uid}: {k} = {ds[uid].get(k)!r}, want {v!r}")
    for k in ("type", "host", "port", "protocol", "secure", "tlsAuthWithCACert", "tlsCACert", "defaultDatabase"):
        if ds["clickhouse"].get(k) != ds["clickhouse-forensics"].get(k):
            errs.append(f"{DATASOURCES}: {k} differs between the two datasources")
    # The plugin's driver sends max_execution_time = int(seconds left of queryTimeout + 5) with
    # every query: above the profile's constraint, ClickHouse refuses the query.
    for uid, profile in (("clickhouse", "grafana"), ("clickhouse-forensics", "forensics")):
        timeout = int(ds[uid].get("queryTimeout") or 60)  # plugin default
        cap = int(PROFILES[profile][1]["max_execution_time"][1])
        if timeout + 5 > cap:
            errs.append(f"{DATASOURCES}: {uid}: queryTimeout {timeout} + 5 exceeds max_execution_time cap {cap}")
    if int(ds["clickhouse-forensics"].get("queryTimeout") or 60) <= 60:
        errs.append(f"{DATASOURCES}: clickhouse-forensics needs a queryTimeout above the 60 s default")


def check_compose():
    env = dict(re.findall(r'(?m)^      (SANZU_CLICKHOUSE_\w+):[ \t]*"?([^"\n]*)"?$', read(COMPOSE)))
    users = ET.fromstring(read(USERS))
    for prefix, user in (("SANZU_CLICKHOUSE_", "grafana"), ("SANZU_CLICKHOUSE_FORENSICS_", "grafana_forensics")):
        got = (env.get(prefix + "USER"), env.get(prefix + "PASSWORD"))
        want = (user, users.findtext(f"users/{user}/password"))
        if got != want:
            errs.append(f"{COMPOSE}: {prefix}USER/PASSWORD {got}, want {want}")


def refs(node):
    if isinstance(node, dict):
        d = node.get("datasource")
        if isinstance(d, dict) and d.get("type") == DS_TYPE:
            yield d.get("uid")
        elif isinstance(d, str):
            yield "by-name:" + d
        for v in node.values():
            yield from refs(v)
    elif isinstance(node, list):
        for v in node:
            yield from refs(v)


def seconds(duration):
    m = re.fullmatch(r"(\d+)([smhd])", duration)
    return int(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)] if m else None


NO_CACHE = re.compile(r"\bSETTINGS\s+use_query_cache\s*=\s*0\s*;?\s*$", re.IGNORECASE)


def cached_queries(d):
    """(where, SQL) of every panel and variable query of the dashboard on uid `clickhouse`."""
    def uid(node, parent=None):
        ds = node.get("datasource") or parent
        return ds.get("uid") if isinstance(ds, dict) else None

    def panels(items):
        for p in items or []:
            for t in p.get("targets") or []:
                if "rawSql" in t and uid(t, p.get("datasource")) == "clickhouse":
                    yield f"panel {p.get('title')!r} {t.get('refId')}", t["rawSql"]
            yield from panels(p.get("panels"))

    yield from panels(d.get("panels"))
    for v in (d.get("templating") or {}).get("list") or []:
        if v.get("type") == "query" and uid(v) == "clickhouse":
            q = v.get("query")
            yield f"variable {v.get('name')}", q.get("rawSql", "") if isinstance(q, dict) else q or ""


def check_dashboards():
    ttl = int(PROFILES["grafana"][0]["query_cache_ttl"])
    seen_raw = False
    for path in sorted(glob.glob(os.path.join(ROOT, "grafana", "dashboards", "*.json"))):
        name = os.path.basename(path)
        d = json.loads(read(path))
        uids = set(refs(d))
        want = "clickhouse-forensics" if name == RAW else "clickhouse"
        seen_raw |= name == RAW
        if uids - {want}:
            errs.append(f"{name}: ClickHouse datasource {sorted(uids - {want})}, want only {want}")
        if name == RAW and want not in uids:
            errs.append(f"{name}: does not use {want}")
        # A cached result must not outlive a dashboard's refresh: where the refresh is shorter than
        # the TTL, every query through the dashboard lane switches the cache off.
        refresh = seconds(d.get("refresh") or "")
        if refresh and refresh < ttl:
            for where, sql in cached_queries(d):
                if not NO_CACHE.search(sql):
                    errs.append(f"{name}: {where}: refresh {d['refresh']} is shorter than query_cache_ttl {ttl}: "
                                "the query must end with SETTINGS use_query_cache = 0")
    if not seen_raw:
        errs.append(f"grafana/dashboards/{RAW} missing")


def main():
    check_users()
    check_server()
    check_datasources()
    check_compose()
    check_dashboards()
    for e in errs:
        print(f"query_lanes_static: {e}")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
