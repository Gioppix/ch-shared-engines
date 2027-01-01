-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- `max_table_size_rows` and the two limits for the bytes were only checked at the beginning of an `INSERT`, against the parts that this server had open.
-- So one insert could add any number of rows, and the statements that copy or attach a partition did not check anything.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, mutations_sync = 2, max_insert_threads = 1;

SELECT 'an insert into several partitions';
CREATE TABLE t_partitions (p UInt8, x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/partitions', '1') PARTITION BY p ORDER BY x
SETTINGS storage_policy = 's3_cache', max_table_size_rows = 3;
-- The first part exceeds the limit and is accepted, the second one is refused.
INSERT INTO t_partitions VALUES (0, 1), (0, 2), (0, 3), (0, 4), (0, 5), (1, 1), (1, 2), (1, 3), (1, 4), (1, 5); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count(), uniqExact(p) FROM t_partitions;

SELECT 'an insert of several blocks';
CREATE TABLE t_blocks (x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/blocks', '1') ORDER BY x
SETTINGS storage_policy = 's3_cache', max_table_size_rows = 250;
INSERT INTO t_blocks SELECT number FROM numbers(1000)
SETTINGS max_block_size = 100, max_insert_block_size = 100, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM t_blocks;

SELECT 'after a start, when no part is open';
SYSTEM RESTART REPLICA t_blocks;
INSERT INTO t_blocks VALUES (1000); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM t_blocks;

SELECT 'merges and mutations go on, and make room';
OPTIMIZE TABLE t_blocks FINAL;
ALTER TABLE t_blocks DELETE WHERE x >= 200;
INSERT INTO t_blocks VALUES (1000);
SELECT count() FROM t_blocks;

SELECT 'copies of a partition';
-- `MOVE PARTITION` is refused if one of the tables can be recovered.
CREATE TABLE t_source (p UInt8, x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/source', '1') PARTITION BY p ORDER BY x
SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
CREATE TABLE t_target (p UInt8, x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/target', '1') PARTITION BY p ORDER BY x
SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
    max_table_size_rows = 10;
-- Each part would fit, all of them together do not.
INSERT INTO t_source SELECT 1, number FROM numbers(6);
INSERT INTO t_source SELECT 1, number + 6 FROM numbers(6);
INSERT INTO t_source SELECT 2, number FROM numbers(5);
INSERT INTO t_target SELECT 1, number + 100 FROM numbers(1);
ALTER TABLE t_target ATTACH PARTITION 1 FROM t_source; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
ALTER TABLE t_target REPLACE PARTITION 1 FROM t_source; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
ALTER TABLE t_source MOVE PARTITION 1 TO TABLE t_target; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT (SELECT count() FROM t_source), (SELECT count() FROM t_target);
ALTER TABLE t_target ATTACH PARTITION 2 FROM t_source;
SELECT count() FROM t_target;

SELECT 'a smaller partition replaces a larger one';
INSERT INTO t_target SELECT 2, number + 100 FROM numbers(15);
INSERT INTO t_target VALUES (3, 1); -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count() FROM t_target;
ALTER TABLE t_target REPLACE PARTITION 2 FROM t_source;
SELECT count() FROM t_target;

SELECT 'a detached partition';
ALTER TABLE t_target DETACH PARTITION 2;
INSERT INTO t_target SELECT 4, number FROM numbers(20);
ALTER TABLE t_target ATTACH PARTITION 2; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT (SELECT count() FROM t_target), (SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_target');
ALTER TABLE t_target MODIFY SETTING max_table_size_rows = 0;
ALTER TABLE t_target ATTACH PARTITION 2;
SELECT (SELECT count() FROM t_target), (SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_target');

SELECT 'the limits for the bytes';
ALTER TABLE t_target MODIFY SETTING max_table_size_bytes_compressed = 1;
ALTER TABLE t_target ATTACH PARTITION 1 FROM t_source; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
ALTER TABLE t_target MODIFY SETTING max_table_size_bytes_compressed = 0, max_table_size_bytes_uncompressed = 1;
ALTER TABLE t_target ATTACH PARTITION 1 FROM t_source; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
ALTER TABLE t_target MODIFY SETTING max_table_size_bytes_uncompressed = 0;
ALTER TABLE t_target ATTACH PARTITION 1 FROM t_source;
SELECT count() FROM t_target;
