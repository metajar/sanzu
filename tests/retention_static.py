#!/usr/bin/env python3
"""Offline check of the tiered raw retention wiring (migration 0213; part of `make test`).

Reads the migrations, config.d/storage.xml, config.d/sanzu.xml and the resolved Compose file
(`docker compose config`, which starts nothing). Checks:
  - the TTL of sanzu.flows_local that the migrations leave behind moves to a volume before it deletes,
    keeps more than 49 h hot (the rollup reconciliation rereads raw that far back) and deletes after
    15 days, the same number as the query-text system logs in config.d/sanzu.xml;
  - that MODIFY TTL does not materialize (materialize_ttl_after_modify = 0: it would rewrite every part);
  - the policy has the built-in policy's volume `default` with disk `default`, first (ClickHouse refuses
    the policy change otherwise), and every `TO VOLUME` names one of its volumes;
  - every ClickHouse replica in <remote_servers> mounts storage.xml and its own named volume at the
    cold disk's path.
Quiet on success; one line per problem and exit 1 otherwise.
"""
import glob
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MIGRATIONS = os.path.join(ROOT, "clickhouse", "migrations")
SERVER = os.path.join(ROOT, "clickhouse", "config", "server")
STORAGE_XML = os.path.join(SERVER, "config.d", "storage.xml")
SANZU_XML = os.path.join(SERVER, "config.d", "sanzu.xml")
COMPOSE_FILE = os.path.join(ROOT, "deploy", "docker", "compose.yaml")
POLICY = "sanzu_tiered"
RETENTION_DAYS = 15
MIN_HOT_HOURS = 49
STORAGE_TARGET = "/etc/clickhouse-server/config.d/storage.xml"

errors = []


def check(ok, message):
    if not ok:
        errors.append(message)
    return ok


def statements(path):
    text = open(path).read()
    text = re.sub(r"--[^\n]*", "", text)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return [" ".join(s.split()) for s in text.split(";") if s.strip()]


def flows_local_changes():
    """(file, statement) of the last MODIFY TTL and storage_policy change of sanzu.flows_local."""
    ttl = policy = None
    for path in sorted(glob.glob(os.path.join(MIGRATIONS, "*.sql"))):
        for s in statements(path):
            if not re.match(r"ALTER TABLE (IF EXISTS )?sanzu\.flows_local\b", s, re.I):
                continue
            if re.search(r"\bMODIFY TTL\b", s, re.I):
                ttl = (os.path.basename(path), s)
            if re.search(r"\bstorage_policy\b", s):
                policy = (os.path.basename(path), s)
    return ttl, policy


def check_migrations(volumes):
    ttl, policy = flows_local_changes()
    check(policy is not None and re.search(r"MODIFY SETTING storage_policy = '%s'" % POLICY, policy[1], re.I),
          "no migration sets storage_policy = '%s' on sanzu.flows_local (last: %s)" % (POLICY, policy))
    for path in sorted(glob.glob(os.path.join(MIGRATIONS, "*.sql"))):
        for s in statements(path):
            for volume in re.findall(r"\bTO VOLUME '([^']*)'", s, re.I):
                check(volume in volumes, "%s: TO VOLUME '%s' is not a volume of %s %s"
                      % (os.path.basename(path), volume, POLICY, sorted(volumes)))
    if not check(ttl is not None, "no migration does MODIFY TTL on sanzu.flows_local"):
        return None
    name, s = ttl
    check(re.search(r"ON CLUSTER '\{cluster\}'", s), "%s: MODIFY TTL without ON CLUSTER '{cluster}'" % name)
    check(re.search(r"\bSETTINGS\b.*\bmaterialize_ttl_after_modify = 0\b", s, re.I),
          "%s: MODIFY TTL without SETTINGS materialize_ttl_after_modify = 0 (rewrites every existing part)" % name)
    body = re.split(r"\bSETTINGS\b", re.split(r"\bMODIFY TTL\b", s, flags=re.I)[1], flags=re.I)[0]
    moves, deletes = [], []
    for rule in body.split(","):
        m = re.fullmatch(r"\s*time_received \+ INTERVAL (\d+) DAY(?: (TO VOLUME '[^']*'|DELETE))?\s*", rule, re.I)
        if not check(m, "%s: unexpected TTL rule: %r" % (name, rule.strip())):
            return None
        (moves if (m.group(2) or "").upper().startswith("TO VOLUME") else deletes).append(int(m.group(1)))
    if not check(len(moves) == 1 and len(deletes) == 1,
                 "%s: want one move rule and one delete rule, got %d and %d" % (name, len(moves), len(deletes))):
        return None
    hot, delete = moves[0], deletes[0]
    check(hot < delete, "%s: move after %d days is not before delete after %d" % (name, hot, delete))
    check(hot * 24 > MIN_HOT_HOURS, "%s: %d hot days do not cover the %d h reconciliation window"
          % (name, hot, MIN_HOT_HOURS))
    check(delete == RETENTION_DAYS, "%s: raw retention is %d days, want %d (PRD S5/X3)" % (name, delete, RETENTION_DAYS))
    return delete


def check_query_log(delete):
    root = ET.parse(SANZU_XML).getroot()
    for log in ("query_log", "query_thread_log", "query_views_log"):
        text = (root.findtext("%s/ttl" % log) or "").strip()
        m = re.fullmatch(r"event_date \+ INTERVAL (\d+) DAY DELETE", text)
        check(m and int(m.group(1)) == delete,
              "config.d/sanzu.xml: %s TTL %r does not match the raw retention of %s days" % (log, text, delete))


def storage():
    """({volume: [disks]} in order, cold disk path) from storage.xml."""
    root = ET.parse(STORAGE_XML).getroot()
    node = root.find("storage_configuration/policies/%s/volumes" % POLICY)
    if node is None:
        errors.append("config.d/storage.xml: no policy %s" % POLICY)
        return {}, None
    volumes = {v.tag: [d.text.strip() for d in v.findall("disk")] for v in node}
    disks = {d.tag: d for d in root.find("storage_configuration/disks")}
    check(list(volumes)[:1] == ["default"] and volumes["default"] == ["default"],
          "config.d/storage.xml: the first volume of %s must be `default` with only disk `default`, got %s"
          % (POLICY, volumes))
    for volume, names in volumes.items():
        for d in names:
            check(d == "default" or d in disks, "config.d/storage.xml: volume %s uses undefined disk %s" % (volume, d))
    cold = volumes.get("cold", [None])[0]
    path = disks[cold].findtext("path") if cold in disks else None
    check(path, "config.d/storage.xml: volume `cold` has no local disk with a path")
    return volumes, path


def check_compose(cold_path):
    replicas = [h.text for h in ET.parse(SANZU_XML).getroot().iterfind("remote_servers/sanzu/shard/replica/host")]
    check(len(replicas) >= 2, "config.d/sanzu.xml: replicas not found in <remote_servers>: %s" % replicas)
    out = subprocess.run(["docker", "compose", "-f", COMPOSE_FILE, "config", "--format", "json"],
                         capture_output=True, text=True)
    if not check(out.returncode == 0, "docker compose config failed: %s" % out.stderr.strip()[-300:]):
        return
    config = json.loads(out.stdout)
    sources = []
    for r in replicas:
        mounts = {m["target"].rstrip("/"): m for m in config["services"].get(r, {}).get("volumes", [])}
        m = mounts.get(STORAGE_TARGET)
        check(m and os.path.realpath(m.get("source", "")) == os.path.realpath(STORAGE_XML),
              "compose: %s does not mount config.d/storage.xml at %s" % (r, STORAGE_TARGET))
        m = mounts.get((cold_path or "").rstrip("/"))
        if check(m and m.get("type") == "volume" and m.get("source") in config.get("volumes", {}),
                 "compose: %s has no named volume at the cold disk path %s" % (r, cold_path)):
            sources.append(m["source"])
    check(len(set(sources)) == len(sources), "compose: replicas share a cold volume: %s" % sources)


def main():
    volumes, cold_path = storage()
    delete = check_migrations(set(volumes))
    if delete is not None:
        check_query_log(delete)
    check_compose(cold_path)
    for e in errors:
        print("retention_static: FAIL: " + e, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
