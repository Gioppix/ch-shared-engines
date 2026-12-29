-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A type of statistics that a column has by `auto_statistics_types` can also be added explicitly. It stays when the setting changes.
-- The table is not dropped at the end: the merge gate compares it with the object storage after the test.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, allow_statistics = 1, mutations_sync = 2, alter_sync = 2;

CREATE TABLE t (a UInt64, b UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06593', '1') ORDER BY a
SETTINGS storage_policy = 's3_cache', auto_statistics_types = 'uniq_v2';
INSERT INTO t SELECT number, number % 10 FROM numbers(1000);

ALTER TABLE t ADD STATISTICS b TYPE uniq_v2;
ALTER TABLE t ADD STATISTICS b TYPE uniq_v2; -- { serverError ILLEGAL_STATISTICS }
ALTER TABLE t MATERIALIZE STATISTICS b;
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY name;

ALTER TABLE t MODIFY SETTING auto_statistics_types = '';
SELECT name, statistics FROM system.columns WHERE database = currentDatabase() AND table = 't' ORDER BY name;
SELECT count() FROM t WHERE b = 3;
