-- ClickHouse 26.8.55.16-lts: after MODIFY TTL on a ReplicatedMergeTree with a delete-only TTL and
-- ttl_only_drop_parts = 1, if the MATERIALIZE TTL mutation empties an expired part, a later mutation
-- of the table does not finish: it waits for a part that does not exist.
--
-- Likely mechanism (source reading, src/Storages/MergeTree/MutateTask.cpp):
-- ExecutableTaskDropTTLExpiredPartsDecorator::replacePartWithEmpty does `part_info.level += 1`, so the
-- committed part is <partition>_0_0_1_1 while the later mutation waits for <partition>_0_0_0_1.
-- With materialize_ttl_recalculate_only = 1 that decorator is not used and the later mutation finishes.
-- Expected: the later mutation finishes in both cases.
--
-- Needs one server with Keeper; no cluster. About 2 minutes (it waits 60 s per case).
--   clickhouse-client --multiquery < this-file
-- Output on 26.8.55.16 (case, command, is_done, parts_to_do_names; partition dates follow the run date):
--   bug      (MATERIALIZE TTL)     1  []
--   bug      (DELETE WHERE k = 1)  0  ['20261025_0_0_0_1']     <- active parts: 20261025_0_0_1_1 (0 rows), ...
--   control  (MATERIALIZE TTL)     1  []
--   control  (DELETE WHERE k = 1)  1  []
-- Also seen, not part of this script: after `restart` of the server the stuck DELETE of `bug` reported
-- is_done = 1 and the empty part was gone (one try, checked 60 s after the restart).

-- ---- bug
DROP TABLE IF EXISTS default.ttl_bug SYNC;
CREATE TABLE default.ttl_bug (t DateTime, k UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/repro/ttl_bug', 'r1')
PARTITION BY toYYYYMMDD(t) ORDER BY t
TTL t + INTERVAL 90 DAY
SETTINGS ttl_only_drop_parts = 1;

INSERT INTO default.ttl_bug VALUES (now() - INTERVAL 45 DAY, 1), (now() - INTERVAL 45 DAY, 2);
INSERT INTO default.ttl_bug VALUES (now() - INTERVAL 5 DAY, 1), (now() - INTERVAL 5 DAY, 2);

-- The 45-day-old part is now expired. Waits for the MATERIALIZE TTL mutation.
ALTER TABLE default.ttl_bug MODIFY TTL t + INTERVAL 30 DAY SETTINGS materialize_ttl_after_modify = 1;
ALTER TABLE default.ttl_bug DELETE WHERE k = 1 SETTINGS mutations_sync = 0;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;

SELECT 'bug', command, is_done, parts_to_do_names, latest_fail_reason
FROM system.mutations WHERE database = 'default' AND table = 'ttl_bug' ORDER BY mutation_id;
SELECT 'bug active parts', name, rows FROM system.parts
WHERE database = 'default' AND table = 'ttl_bug' AND active ORDER BY name;

-- ---- control (the setting 0214 uses)
DROP TABLE IF EXISTS default.ttl_control SYNC;
CREATE TABLE default.ttl_control (t DateTime, k UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/repro/ttl_control', 'r1')
PARTITION BY toYYYYMMDD(t) ORDER BY t
TTL t + INTERVAL 90 DAY
SETTINGS ttl_only_drop_parts = 1, materialize_ttl_recalculate_only = 1;

INSERT INTO default.ttl_control VALUES (now() - INTERVAL 45 DAY, 1), (now() - INTERVAL 45 DAY, 2);
INSERT INTO default.ttl_control VALUES (now() - INTERVAL 5 DAY, 1), (now() - INTERVAL 5 DAY, 2);

-- The 45-day-old part is now expired. Waits for the MATERIALIZE TTL mutation.
ALTER TABLE default.ttl_control MODIFY TTL t + INTERVAL 30 DAY SETTINGS materialize_ttl_after_modify = 1;
ALTER TABLE default.ttl_control DELETE WHERE k = 1 SETTINGS mutations_sync = 0;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;

SELECT 'control', command, is_done, parts_to_do_names, latest_fail_reason
FROM system.mutations WHERE database = 'default' AND table = 'ttl_control' ORDER BY mutation_id;
SELECT 'control active parts', name, rows FROM system.parts
WHERE database = 'default' AND table = 'ttl_control' AND active ORDER BY name;
