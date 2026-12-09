# T13 ALTER probes on scratch tables. Run from the repo root against a ClickHouse stack with migrations applied.
import subprocess, time
C = "docker compose --env-file .env -f deploy/docker/compose.yaml exec -T".split()
def q(sql, r="clickhouse-01"):
    p = subprocess.run(C + [r, "clickhouse-client", "--multiquery", "-q", sql], capture_output=True, text=True, timeout=200, stdin=subprocess.DEVNULL)
    if p.returncode: print("ERR", r, p.stderr[:400])
    return p.stdout.strip()
def make(name, extra=""):
    q(f"DROP TABLE IF EXISTS sanzu.{name} ON CLUSTER '{{cluster}}' SYNC")
    q(f"CREATE TABLE sanzu.{name} ON CLUSTER '{{cluster}}' (t DateTime, k UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{shard}}/{{database}}/{{table}}', '{{replica}}') PARTITION BY toYYYYMMDD(t) ORDER BY t TTL t + INTERVAL 90 DAY SETTINGS ttl_only_drop_parts = 1 {extra}")
    for d in (45, 5):
        q(f"INSERT INTO sanzu.{name} VALUES (now() - INTERVAL {d} DAY, 1), (now() - INTERVAL {d} DAY, 2)")
def state(name, r):
    return (q(f"SELECT groupArray((name, rows)) FROM (SELECT name, rows FROM system.parts WHERE table='{name}' AND active ORDER BY name)", r),
            q(f"SELECT groupArray((substring(command,1,24), is_done, parts_to_do_names)) FROM system.mutations WHERE table='{name}'", r))
for name, pre in (("p_plain", None), ("p_recalc", "MODIFY SETTING materialize_ttl_recalculate_only = 1")):
    make(name)
    if pre: q(f"ALTER TABLE sanzu.{name} ON CLUSTER '{{cluster}}' {pre}")
    q(f"ALTER TABLE sanzu.{name} ON CLUSTER '{{cluster}}' MODIFY TTL t + INTERVAL 30 DAY SETTINGS materialize_ttl_after_modify = 1")
    time.sleep(20)
    print(name, "after MODIFY TTL", state(name, "clickhouse-01"))
    q(f"ALTER TABLE sanzu.{name} DELETE WHERE k = 1")
    time.sleep(60)
    for r in ("clickhouse-01", "clickhouse-02"):
        print(name, "60 s after DELETE", r, state(name, r), q(f"SELECT count(), countIf(t < now() - INTERVAL 40 DAY) FROM sanzu.{name}", r))
for name in ("p_plain", "p_recalc"):
    q(f"DROP TABLE IF EXISTS sanzu.{name} ON CLUSTER '{{cluster}}' SYNC")
def events():
    return q("SELECT groupArray((event, value)) FROM (SELECT event, value FROM system.events WHERE event IN ('MutationAllPartColumns','MutationSomePartColumns') ORDER BY event)")
def parts(n):
    return q(f"SELECT groupArray((name, part_type, disk_name, delete_ttl_info_max, `move_ttl_info.max`)) FROM system.parts WHERE table='{n}' AND active")
def create(n):
    q(f"DROP TABLE IF EXISTS sanzu.{n} SYNC")
    q(f"CREATE TABLE sanzu.{n} (t DateTime, a UInt64, b String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{shard}}/{{database}}/{n}', '{{replica}}') PARTITION BY toYYYYMMDD(t) ORDER BY t TTL t + INTERVAL 15 DAY SETTINGS ttl_only_drop_parts = 1, min_bytes_for_wide_part = 0")
    q(f"INSERT INTO sanzu.{n} SELECT now() - INTERVAL 5 DAY, number, toString(number) FROM numbers(100000)")
    q(f"ALTER TABLE sanzu.{n} MODIFY SETTING storage_policy = 'sanzu_tiered'")
def ttl(n, d, extra=""):
    q(f"ALTER TABLE sanzu.{n} MODIFY TTL t + INTERVAL 3 DAY TO VOLUME 'cold', t + INTERVAL {d} DAY DELETE {extra}")
def muts(n):
    return q(f"SELECT groupArray((mutation_id, is_done)) FROM system.mutations WHERE table='{n}'")
for n in ("p_ops", "p_default"):
    create(n)
    print(n, "seeded:", parts(n))
    ttl(n, 15, "SETTINGS materialize_ttl_after_modify = 0"); time.sleep(10)
    print(n, "after 0213 form: mutations", muts(n), parts(n))
    if n == "p_ops":
        q(f"ALTER TABLE sanzu.{n} MODIFY SETTING materialize_ttl_recalculate_only = 1")
    before = events(); ttl(n, 30); time.sleep(30)
    print(n, "MODIFY TTL to 30 d: events", before, "->", events(), "mutations", muts(n), parts(n))
q("ALTER TABLE sanzu.p_ops MODIFY SETTING storage_policy = 'default'")
for n in ("p_ops", "p_default"):
    q(f"DROP TABLE IF EXISTS sanzu.{n} ON CLUSTER '{{cluster}}' SYNC")

