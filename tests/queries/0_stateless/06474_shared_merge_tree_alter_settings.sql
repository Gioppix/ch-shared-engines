-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- `ALTER` of settings and comments of a `SharedMergeTree` changes only the table on this server, as for `ReplicatedMergeTree`.
-- The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, select_sequential_consistency = 1;

CREATE TABLE r1 (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 0, old_parts_lifetime = 50, index_granularity = 8192;
CREATE TABLE r2 (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '2') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 0, old_parts_lifetime = 50, index_granularity = 8192;

CREATE VIEW definitions AS
SELECT name, extract(engine_full, 'min_bytes_for_wide_part = ([^,]*)') AS wide, extract(engine_full, 'old_parts_lifetime = ([^,]*)') AS lifetime, comment,
    (SELECT any(c.comment) FROM system.columns AS c WHERE c.database = currentDatabase() AND c.table = 'r1' AND c.name = 'v') AS comment_of_v_in_r1
FROM system.tables WHERE database = currentDatabase() AND name IN ('r1', 'r2');

SELECT '-- settings';
INSERT INTO r1 VALUES (1, 'a');
ALTER TABLE r1 MODIFY SETTING min_bytes_for_wide_part = 0, old_parts_lifetime = 100;
INSERT INTO r1 VALUES (2, 'b');
INSERT INTO r2 VALUES (3, 'c');
SELECT * FROM definitions ORDER BY name;
SELECT count() FROM r1;
SELECT name, part_type FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active ORDER BY name;

SELECT '-- comments, and both in one statement';
ALTER TABLE r1 MODIFY COMMENT 'of the table';
ALTER TABLE r1 COMMENT COLUMN v 'of the column';
SELECT * FROM definitions ORDER BY name;
ALTER TABLE r1 MODIFY COMMENT 'changed', MODIFY COLUMN v COMMENT 'changed too', RESET SETTING old_parts_lifetime;
SELECT * FROM definitions ORDER BY name;

SELECT '-- the table can be attached again, and another replica can be created';
DETACH TABLE r1;
ATTACH TABLE r1;
SELECT * FROM definitions ORDER BY name;
SELECT count(), sum(k) FROM r1;
CREATE TABLE r3 (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '3') ORDER BY k SETTINGS storage_policy = 's3_cache', index_granularity = 8192;
SELECT count(), sum(k) FROM r3;

SELECT '-- what CREATE refuses is refused here too, and nothing changes';
ALTER TABLE r1 MODIFY SETTING allow_remote_fs_zero_copy_replication = 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE r1 MODIFY SETTING table_readonly = 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE r1 MODIFY SETTING leader_election = 1; -- { serverError READONLY_SETTING }
ALTER TABLE r1 MODIFY SETTING storage_policy = 's3_no_cache'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE r1 MODIFY SETTING disk = 's3_cache'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE r1 RESET SETTING storage_policy; -- { serverError BAD_ARGUMENTS }
ALTER TABLE r1 MODIFY COMMENT 'refused', MODIFY SETTING index_granularity = 1000; -- { serverError READONLY_SETTING }
ALTER TABLE r1 MODIFY SETTING index_granularity_bytes = 1000000; -- { serverError READONLY_SETTING }
ALTER TABLE r1 MODIFY COMMENT 'refused', MODIFY SETTING no_such_setting = 1; -- { serverError UNKNOWN_SETTING }
ALTER TABLE r1 MODIFY COMMENT 'refused', MODIFY SETTING number_of_free_entries_in_pool_to_lower_max_size_of_merge = 1000000; -- { serverError BAD_ARGUMENTS }
ALTER TABLE r1 MODIFY SETTING index_granularity = 8192;
SELECT * FROM definitions ORDER BY name;

SELECT '-- the merge uses the settings of its server';
OPTIMIZE TABLE r1 PARTITION tuple() SETTINGS optimize_throw_if_noop = 1;
SELECT name, part_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;
CHECK TABLE r2 SETTINGS check_query_single_value_result = 1;
