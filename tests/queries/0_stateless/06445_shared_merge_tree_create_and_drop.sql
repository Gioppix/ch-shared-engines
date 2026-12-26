-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

SELECT '-- the engine keeps its arguments';
CREATE TABLE r1 (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06445', 'r1') ORDER BY k SETTINGS storage_policy = 's3_cache';
SELECT engine, replace(extract(engine_full, '^[^)]+\\)'), currentDatabase(), 'default') FROM system.tables WHERE database = currentDatabase() AND name = 'r1';

SELECT '-- a second replica, with the structure from Keeper';
CREATE TABLE r2 ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06445', 'r2') ORDER BY k SETTINGS storage_policy = 's3_cache';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'r2' ORDER BY position;
SELECT table, engine, is_readonly, readonly_start_time, is_session_expired, replica_name, total_replicas, active_replicas, mapSort(replica_is_active), zookeeper_exception
FROM system.replicas WHERE database = currentDatabase() ORDER BY table;
SELECT count(), sum(k) FROM r1;
SELECT * FROM r2;

SELECT '-- a replica name belongs to one table';
CREATE TABLE r3 (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06445', 'r1') ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError REPLICA_ALREADY_EXISTS }

SELECT '-- another definition or another place of the data';
CREATE TABLE r3 (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06445', 'r3') ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError INCOMPATIBLE_COLUMNS }
CREATE TABLE r3 (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06445', 'r3') ORDER BY v SETTINGS storage_policy = 's3_cache'; -- { serverError METADATA_MISMATCH }
CREATE TABLE r3 (k UInt64, v String) ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{database}/06445', 'r3') ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError METADATA_MISMATCH }
SELECT count() FROM system.tables WHERE database = currentDatabase();
SELECT name FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() || '/06445/members' ORDER BY name;

SELECT '-- a detached replica keeps its name';
DETACH TABLE r1;
SELECT table, total_replicas, active_replicas, mapSort(replica_is_active) FROM system.replicas WHERE database = currentDatabase();
ATTACH TABLE r1;
SELECT table, is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase() ORDER BY table;

SELECT '-- rename';
RENAME TABLE r1 TO r1_new;
EXCHANGE TABLES r1_new AND r2;
SELECT table, replica_name, is_readonly FROM system.replicas WHERE database = currentDatabase() ORDER BY table;
EXCHANGE TABLES r1_new AND r2;
RENAME TABLE r1_new TO r1;

SELECT '-- the last replica drops the table';
DROP TABLE r1 SYNC;
SELECT table, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase();
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, currentDatabase() || '/06445') > 0;
DROP TABLE r2 SYNC;
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/' || currentDatabase() AND name = '06445';
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, currentDatabase() || '/06445') > 0;
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/dropped_tables' AND position(value, currentDatabase() || '/06445') > 0;

SELECT '-- the path is free at once, also for another structure';
CREATE TABLE r1 (a Date) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06445', 'r1') ORDER BY a SETTINGS storage_policy = 's3_cache';
SELECT count() FROM r1;
DROP TABLE r1 SYNC;

SELECT '-- all engines';
CREATE TABLE e1 (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/{table}/{shard}', '{replica}') ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE e2 (k UInt64, ver UInt64, del UInt8) ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{database}/06445_e2', '1', ver, del) ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE e3 (k UInt64, a UInt64, b UInt64) ENGINE = SharedSummingMergeTree('/clickhouse/tables/{database}/06445_e3', '1', (a, b)) ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE e4 (k UInt64, a AggregateFunction(sum, UInt64)) ENGINE = SharedAggregatingMergeTree('/clickhouse/tables/{database}/06445_e4', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE e5 (k UInt64, sign Int8) ENGINE = SharedCollapsingMergeTree('/clickhouse/tables/{database}/06445_e5', '1', sign) ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE e6 (k UInt64, sign Int8, ver UInt64) ENGINE = SharedVersionedCollapsingMergeTree('/clickhouse/tables/{database}/06445_e6', '1', sign, ver) ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE e7 (k UInt64, a Nullable(UInt64)) ENGINE = SharedCoalescingMergeTree('/clickhouse/tables/{database}/06445_e7', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE e8 (key UInt32, Path String, Time DateTime('UTC'), Value Float64, Version UInt32) ENGINE = SharedGraphiteMergeTree('/clickhouse/tables/{database}/06445_e8', '1', 'graphite_rollup') ORDER BY key SETTINGS storage_policy = 's3_cache';
SELECT table, engine, is_readonly FROM system.replicas WHERE database = currentDatabase() ORDER BY table;
SELECT count() FROM e2 FINAL;

DROP TABLE e1 SYNC;
DROP TABLE e2 SYNC;
DROP TABLE e3 SYNC;
DROP TABLE e4 SYNC;
DROP TABLE e5 SYNC;
DROP TABLE e6 SYNC;
DROP TABLE e7 SYNC;
DROP TABLE e8 SYNC;
