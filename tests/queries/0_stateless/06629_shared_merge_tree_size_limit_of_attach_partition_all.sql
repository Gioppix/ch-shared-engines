-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- `ATTACH PARTITION ALL FROM` checked `max_table_size_rows` for each partition by itself, and did not see the partition that it had attached just before.
-- So it stopped halfway, and too late. As with `MergeTree`, the statement is refused as a whole.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0;

CREATE TABLE t_source (p UInt8, x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/source', '1') PARTITION BY p ORDER BY x
SETTINGS storage_policy = 's3_cache';
CREATE TABLE t_target (p UInt8, x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/target', '1') PARTITION BY p ORDER BY x
SETTINGS storage_policy = 's3_cache', max_table_size_rows = 25;
INSERT INTO t_source SELECT number % 5, number FROM numbers(50);

SELECT 'more than the limit';
ALTER TABLE t_target ATTACH PARTITION ALL FROM t_source; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count(), uniqExact(p) FROM t_target;

SELECT 'as many rows as the limit allows';
ALTER TABLE t_target MODIFY SETTING max_table_size_rows = 50;
ALTER TABLE t_target ATTACH PARTITION ALL FROM t_source;
SELECT count(), uniqExact(p), sum(x) FROM t_target;

SELECT 'the table is full';
ALTER TABLE t_target ATTACH PARTITION ALL FROM t_source; -- { serverError TABLE_SIZE_LIMIT_EXCEEDED }
SELECT count(), uniqExact(p) FROM t_target;
