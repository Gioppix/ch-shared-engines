-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

SET enable_unique_key = 1;
SET allow_deprecated_syntax_for_merge_tree = 1;

SELECT '-- refused at CREATE';
CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1') ORDER BY k SETTINGS storage_policy = 'default'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t (k UInt64, d DateTime) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1') ORDER BY k TTL d TO DISK 's3_cache' SETTINGS storage_policy = 's3_cache'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', allow_remote_fs_zero_copy_replication = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', leader_election = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1') ORDER BY k UNIQUE KEY k SETTINGS storage_policy = 's3_cache'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t (d Date, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1', d, k, 8192); -- { serverError BAD_ARGUMENTS }
CREATE TEMPORARY TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError INCORRECT_QUERY }
CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', 'replicas') ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', 'dropped') ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = currentDatabase();
SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = currentDatabase();

SELECT '-- not implemented';
CREATE TABLE t (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06446', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE m (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_cache';
INSERT INTO t VALUES (1, 'a'); -- { serverError NOT_IMPLEMENTED }
OPTIMIZE TABLE t FINAL; -- { serverError NOT_IMPLEMENTED }
TRUNCATE TABLE t; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t ADD COLUMN c UInt8; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t MODIFY SETTING parts_to_throw_insert = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t MODIFY COMMENT 'c'; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t DELETE WHERE k = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t UPDATE v = '' WHERE k = 1; -- { serverError NOT_IMPLEMENTED }
DELETE FROM t WHERE k = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t DROP PARTITION ID 'all'; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t DROP PART 'all_1_1_0'; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t DETACH PARTITION ID 'all'; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t ATTACH PARTITION ID 'all'; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t FREEZE; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t REPLACE PARTITION ID 'all' FROM m; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t MOVE PARTITION ID 'all' TO TABLE m; -- { serverError NOT_IMPLEMENTED }
SYSTEM SYNC REPLICA t; -- { serverError NOT_IMPLEMENTED }
SELECT count() FROM t SETTINGS select_sequential_consistency = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the table still works';
SELECT count() FROM t;
CHECK TABLE t SETTINGS check_query_single_value_result = 1;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't';
SELECT count() FROM system.mutations WHERE database = currentDatabase();
DROP TABLE t SYNC;
DROP TABLE m SYNC;
