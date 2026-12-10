#!/usr/bin/env python3
"""Tiered raw retention on the running Docker stack (`make test-tiered-retention`; needs `make up`).

Default run, on both replicas:
  - sanzu.flows_local uses the storage policy sanzu_tiered with the 0213 TTL, and no MATERIALIZE TTL
    mutation was ever started on it;
  - synthetic flows of one exporter address no other test uses, inserted through sanzu.flows at now-1h
    (must be on disk `default`) and at now-4d (must reach disk `cold`, at insert or by a background
    move), with the move and delete times ClickHouse recorded for the old part;
  - their partitions are moved by hand (ALTER ... MOVE PARTITION) between the volumes, there and back.
    Before and after every move, on each replica's _local tables and through the Distributed tables:
    flows / bytes / packets per bucket in flows, flows_1m, flows_5m and flows_1h equal what was inserted.
The test's rows are deleted afterwards.

Upgrade path (run by hand, see docs/benchmarks/tiered-retention.md): `--upgrade-seed FILE` on a stack
without 0213 stores rows and records their parts; after the upgrade, `--upgrade-verify FILE` checks that
no part was rewritten or moved, that each still carries its 15-day delete time and no move time, and
that the totals are unchanged. It then removes the rows.
"""
import argparse
import json
import os
import random
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPLICAS = ("clickhouse-01", "clickhouse-02")
RAW = "flows"
ROLLUPS = {"flows_1m": 60, "flows_5m": 300, "flows_1h": 3600}
# Every table the inserted rows reach (the sketch tables of 0211 only need cleaning up).
CLEANUP = (RAW,) + tuple(ROLLUPS) + ("flows_distinct_5m", "flows_distinct_1h")
POLICY = "sanzu_tiered"
HOT, COLD = "default", "cold"  # volume names and, with one disk each, disk names
HOT_DAYS, DELETE_DAYS = 3, 15
DAY = 86400
ROWS_PER_AGE = 200


class Fail(Exception):
    pass


def env_file():
    return os.environ.get("ENV_FILE", os.path.join(ROOT, ".env"))


def env(name, default):
    try:
        with open(env_file()) as f:
            for line in f:
                if line.startswith(name + "="):
                    return line.split("=", 1)[1].strip() or default
    except OSError:
        pass
    return default


def compose():
    cmd = ["docker", "compose"]
    if os.path.exists(env_file()):
        cmd += ["--env-file", env_file()]
    return cmd + ["-f", os.path.join(ROOT, "deploy", "docker", "compose.yaml")]


def on(replica, sql, timeout=300):
    """Run SQL with clickhouse-client inside one replica; rows of TSV."""
    p = subprocess.run(compose() + ["exec", "-T", replica, "clickhouse-client", "--query", sql],
                       capture_output=True, text=True, timeout=timeout, stdin=subprocess.DEVNULL)
    if p.returncode != 0:
        raise Fail("%s: %s: %s" % (replica, sql[:100], p.stderr.strip()[:500]))
    return [line.split("\t") for line in p.stdout.splitlines()]


def insert(rows):
    """INSERT through the Distributed table, waiting until the rows are on a replica."""
    url = "http://localhost:%s/?%s" % (env("CLICKHOUSE_HTTP_PORT", "8123"), urllib.parse.urlencode(
        {"query": "INSERT INTO sanzu.flows FORMAT JSONEachRow", "distributed_foreground_insert": 1}))
    body = "\n".join(map(json.dumps, rows)).encode()
    try:
        urllib.request.urlopen(urllib.request.Request(url, data=body), timeout=120).close()
    except urllib.error.HTTPError as e:
        raise Fail("insert: %s" % e.read().decode(errors="replace")[:500])
    except OSError as e:
        raise Fail("ClickHouse HTTP not answering (make up?): %s" % e)


def make_rows(exporter, times):
    rows = []
    for n, t in enumerate(times):
        rows.append({"time_received": t, "time_flow_start": t - 5, "time_flow_end": t, "sampling_rate": 1000,
                     "flow_type": "TEST-TIERED", "exporter_address": exporter, "in_if_index": 1 + n % 3,
                     "out_if_index": 9, "src_addr": "2001:db8:71::%x" % (n % 50 + 1),
                     "dst_addr": "2001:db8:72::1", "src_port": 40000 + n % 100, "dst_port": 443,
                     "ip_version": 6, "proto": 6, "bytes": 1000 + n, "packets": 1 + n % 7})
    return rows


def times_at(start):
    """ROWS_PER_AGE timestamps over 20 minutes from `start`, kept inside start's UTC day (one partition)."""
    start = min(start, start - start % DAY + DAY - 1200)
    return [start + (n * 1200) // ROWS_PER_AGE for n in range(ROWS_PER_AGE)]


def where(exporter):
    return "exporter_address = toIPv6('%s')" % exporter


def expected(rows, seconds):
    out = {}
    for r in rows:
        b = out.setdefault(r["time_received"] // seconds * seconds, [0, 0, 0])
        b[0] += 1
        b[1] += r["bytes"]
        b[2] += r["packets"]
    return out


def totals(table, source, exporter):
    """{bucket start: [flows, bytes, packets]} per tier, from the _local or the Distributed tables."""
    parts = []
    suffix = "_local" if source in REPLICAS else ""
    for tier, seconds in [(RAW, 60)] + list(ROLLUPS.items()):
        if table and tier != table:
            continue
        flows = "count()" if tier == RAW else "sum(flow_count)"
        bucket = "intDiv(toUnixTimestamp(time_received), %d) * %d" % (seconds, seconds)
        parts.append("SELECT '%s', %s, %s, sum(bytes), sum(packets) FROM sanzu.%s%s WHERE %s GROUP BY 1, 2"
                     % (tier, bucket, flows, tier, suffix, where(exporter)))
    out = {tier: {} for tier in [RAW] + list(ROLLUPS)}
    replica = source if source in REPLICAS else REPLICAS[0]
    for tier, bucket, flows, nbytes, packets in on(replica, " UNION ALL ".join(parts)):
        out[tier][int(bucket)] = [int(flows), int(nbytes), int(packets)]
    return out


def verify_totals(rows, exporter, step):
    want = {tier: expected(rows, s) for tier, s in [(RAW, 60)] + list(ROLLUPS.items())}
    for source in REPLICAS + ("Distributed",):
        got = totals(None, source, exporter)
        for tier in want:
            if got[tier] != want[tier]:
                bad = sorted(set(got[tier]) ^ set(want[tier])
                             | {b for b in set(got[tier]) & set(want[tier]) if got[tier][b] != want[tier][b]})
                raise Fail("%s: %s on %s differs from what was inserted in %d bucket(s), first %s: "
                           "[flows, bytes, packets] got %s want %s"
                           % (step, tier, source, len(bad), bad[0], got[tier].get(bad[0]), want[tier].get(bad[0])))


def sync():
    for r in REPLICAS:
        for t in (RAW,) + tuple(ROLLUPS):
            on(r, "SYSTEM SYNC REPLICA sanzu.%s_local" % t)


def placement(replica, exporter, lo, hi):
    """{(partition id, part, disk): rows} of the test rows with lo <= time_received < hi."""
    got = on(replica, "SELECT _partition_id, _part, _disk_name, count() FROM sanzu.flows_local WHERE %s "
                      "AND time_received >= %d AND time_received < %d GROUP BY 1, 2, 3 ORDER BY 1, 2"
             % (where(exporter), lo, hi))
    return {(p, part, disk): int(n) for p, part, disk, n in got}


def disks_of(replica, exporter, span):
    return {disk for _, _, disk in placement(replica, exporter, *span)}


def disk_free():
    return ", ".join("%s %s: %s %% free" % (r, name, pct) for r in REPLICAS for name, pct in on(
        r, "SELECT name, round(100 * free_space / total_space) FROM system.disks ORDER BY name"))


def wait_disk(replica, exporter, span, disk, timeout, what):
    end = time.time() + timeout
    while True:
        got = disks_of(replica, exporter, span)
        if got == {disk}:
            return
        if time.time() > end:
            raise Fail("%s: on %s the test rows are on disk(s) %s after %d s, want %s (%s; below 10 %% free "
                       "on `default`, move_factor moves parts to `cold` early)"
                       % (what, replica, sorted(got), timeout, disk, disk_free()))
        time.sleep(2)


def move(replica, exporter, span, volume, timeout):
    """MOVE the partition(s) holding the test rows. Retries while a merge or another move holds a part."""
    end = time.time() + timeout
    while True:
        error = None
        for partition in sorted({p for p, _, _ in placement(replica, exporter, *span)}):
            try:
                on(replica, "ALTER TABLE sanzu.flows_local MOVE PARTITION ID '%s' TO VOLUME '%s'"
                   % (partition, volume))
            except Fail as e:
                if "already on volume" not in str(e):
                    error = e
        if error is None:
            return
        if time.time() > end:
            raise Fail("MOVE to %s: %s" % (volume, error))
        time.sleep(2)


def check_schema():
    for r in REPLICAS:
        got = on(r, "SELECT storage_policy, engine_full FROM system.tables "
                    "WHERE database = 'sanzu' AND name = 'flows_local'")
        if not got:
            raise Fail("%s: no sanzu.flows_local" % r)
        policy, engine = got[0]
        if policy != POLICY:
            raise Fail("%s: flows_local storage_policy is %s, want %s (migration 0213)" % (r, policy, POLICY))
        for want in ("toIntervalDay(%d) TO VOLUME \\'%s\\'" % (HOT_DAYS, COLD),
                     "toIntervalDay(%d)" % DELETE_DAYS):
            if want not in engine and want.replace("\\", "") not in engine:
                raise Fail("%s: flows_local TTL lacks %s: %s" % (r, want.replace("\\", ""), engine))
        mutations = on(r, "SELECT mutation_id, command FROM system.mutations WHERE database = 'sanzu' "
                          "AND table = 'flows_local' AND command LIKE '%MATERIALIZE TTL%'")
        if mutations:
            raise Fail("%s: a MATERIALIZE TTL mutation ran on flows_local (0213 must not start one): %s"
                       % (r, mutations))


def cleanup(exporter):
    for t in CLEANUP:
        try:
            on(REPLICAS[0], "ALTER TABLE sanzu.%s_local DELETE WHERE %s "
                            "SETTINGS mutations_sync = 2" % (t, where(exporter)))
        except (Fail, subprocess.TimeoutExpired) as e:
            print("tiered_retention: cleanup of %s_local for %s failed: %s" % (t, exporter, e), file=sys.stderr)


def new_exporter():
    return "2001:db8:71:%x::%x" % (random.randrange(1, 0xffff), random.randrange(1, 0xffff))


def span(times):
    return (times[0], times[-1] + 1)


def ttl_info(replica, part):
    """(delete max, [move max, ...]) as ClickHouse recorded them for an active part of flows_local."""
    got = on(replica, "SELECT toUnixTimestamp(delete_ttl_info_max), "
                      "arrayStringConcat(arrayMap(t -> toString(toUnixTimestamp(t)), `move_ttl_info.max`), ',') "
                      "FROM system.parts WHERE database = 'sanzu' AND table = 'flows_local' AND active "
                      "AND name = '%s'" % part)
    if not got:
        raise Fail("%s: part %s is not active" % (replica, part))
    delete, moves = got[0][0], got[0][1] if len(got[0]) > 1 else ""
    return int(delete), [int(x) for x in moves.split(",") if x]


def run(timeout):
    check_schema()
    exporter = new_exporter()
    now = int(time.time())
    recent, old = times_at(now - 3600), times_at(now - 4 * DAY)
    rows = make_rows(exporter, recent + old)
    recent_span, old_span = span(recent), span(old)
    try:
        insert(rows)
        sync()
        first = {r: sorted(disks_of(r, exporter, old_span)) for r in REPLICAS}
        for r in REPLICAS:
            wait_disk(r, exporter, recent_span, HOT, 10, "rows of now-1h")
            wait_disk(r, exporter, old_span, COLD, timeout, "rows of now-4d")
            for _, part, _ in placement(r, exporter, *old_span):
                delete, moves = ttl_info(r, part)
                if delete != old[-1] + DELETE_DAYS * DAY or moves != [old[-1] + HOT_DAYS * DAY]:
                    raise Fail("%s: part %s records delete %s, move %s; want %s, [%s]"
                               % (r, part, delete, moves, old[-1] + DELETE_DAYS * DAY, old[-1] + HOT_DAYS * DAY))
        verify_totals(rows, exporter, "after insert")
        # Recent rows: to cold and back. Nothing but these commands (or a full disk) moves them.
        for volume in (COLD, HOT):
            for r in REPLICAS:
                verify_totals(rows, exporter, "before moving now-1h to %s on %s" % (volume, r))
                move(r, exporter, recent_span, volume, timeout)
                wait_disk(r, exporter, recent_span, volume, timeout, "moved now-1h to %s" % volume)
                verify_totals(rows, exporter, "after moving now-1h to %s on %s" % (volume, r))
        # Old rows: back to the hot volume, then to cold again. Their move TTL is past, so the
        # background mover may return them at any moment: their disk after the first move is not asserted.
        seen_hot = {}
        for r in REPLICAS:
            verify_totals(rows, exporter, "before moving now-4d to %s on %s" % (HOT, r))
            move(r, exporter, old_span, HOT, timeout)
            seen_hot[r] = sorted(disks_of(r, exporter, old_span))
            verify_totals(rows, exporter, "after moving now-4d to %s on %s" % (HOT, r))
            move(r, exporter, old_span, COLD, timeout)
            wait_disk(r, exporter, old_span, COLD, timeout, "moved now-4d back to cold")
            verify_totals(rows, exporter, "after moving now-4d to cold on %s" % r)
        print("tiered_retention: ok (%d rows; now-4d disks right after insert: %s; right after the move to "
              "hot: %s)" % (len(rows), first, seen_hot))
    finally:
        cleanup(exporter)


def upgrade_seed(path):
    got = on(REPLICAS[0], "SELECT storage_policy FROM system.tables WHERE database = 'sanzu' "
                          "AND name = 'flows_local'")
    if got != [["default"]]:
        raise Fail("--upgrade-seed needs a stack without 0213; flows_local storage_policy is %s" % got)
    exporter = new_exporter()
    now = int(time.time())
    times = [times_at(now - 5 * DAY), times_at(now - 3600)]
    rows = make_rows(exporter, times[0] + times[1])
    insert(rows)
    sync()
    verify_totals(rows, exporter, "before the upgrade")
    # Only the 5-day-old part is recorded: today's partition is still merging with generator traffic.
    parts = {r: sorted([part, disk, n] for (_, part, disk), n in placement(r, exporter, *span(times[0])).items())
             for r in REPLICAS}
    with open(path, "w") as f:
        json.dump({"exporter": exporter, "times": times, "parts": parts}, f)
    print("tiered_retention: seeded %d rows of %s; state in %s" % (len(rows), exporter, path))


def upgrade_verify(path, timeout):
    with open(path) as f:
        state = json.load(f)
    exporter, old, recent = state["exporter"], state["times"][0], state["times"][1]
    rows = make_rows(exporter, old + recent)
    check_schema()
    sync()
    # Give the background mover time to act, if it were going to.
    time.sleep(30)
    for r in REPLICAS:
        got = sorted([part, disk, n] for (_, part, disk), n in placement(r, exporter, *span(old)).items())
        if got != state["parts"][r]:
            raise Fail("%s: the pre-upgrade parts changed [part, disk, rows]: before %s, after %s"
                       % (r, state["parts"][r], got))
        for part, _, _ in got:
            delete, moves = ttl_info(r, part)
            if delete != old[-1] + DELETE_DAYS * DAY or moves:
                raise Fail("%s: pre-upgrade part %s records delete %s, move %s; want %s and no move time"
                           % (r, part, delete, moves, old[-1] + DELETE_DAYS * DAY))
    verify_totals(rows, exporter, "after the upgrade")
    for r in REPLICAS:
        for volume in (COLD, HOT):
            move(r, exporter, span(old), volume, timeout)
            wait_disk(r, exporter, span(old), volume, timeout, "moved a pre-upgrade part to %s" % volume)
            verify_totals(rows, exporter, "after moving a pre-upgrade part to %s on %s" % (volume, r))
    print("tiered_retention: upgrade ok (%d rows; pre-upgrade parts %s)" % (len(rows), state["parts"]))
    cleanup(exporter)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = p.add_mutually_exclusive_group()
    group.add_argument("--upgrade-seed", metavar="FILE", help="on a stack without 0213: store rows, record them")
    group.add_argument("--upgrade-verify", metavar="FILE", help="after upgrading that stack: check them")
    p.add_argument("--timeout", type=int, default=120, help="seconds to wait for each move (default 120)")
    args = p.parse_args()
    try:
        if args.upgrade_seed:
            upgrade_seed(args.upgrade_seed)
        elif args.upgrade_verify:
            upgrade_verify(args.upgrade_verify, args.timeout)
        else:
            run(args.timeout)
    except (Fail, subprocess.TimeoutExpired, OSError) as e:
        print("tiered_retention: FAIL: %s" % e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
