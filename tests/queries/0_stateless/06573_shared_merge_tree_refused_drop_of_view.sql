-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- `max_table_size_to_drop` refuses to drop a view if its inner table is too large. Then the view has to stay connected with its source:
-- otherwise later inserts are confirmed and do not reach it.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0;

CREATE TABLE source (n UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW v ENGINE = SharedMergeTree ORDER BY n SETTINGS storage_policy = 's3_cache' AS SELECT n FROM source;
INSERT INTO source VALUES (1);

DROP TABLE v SETTINGS max_table_size_to_drop = 1; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
SELECT dependencies_table FROM system.tables WHERE database = currentDatabase() AND name = 'source';
INSERT INTO source VALUES (2);
SELECT 'after DROP TABLE', groupArray(n) FROM (SELECT n FROM v ORDER BY n);

DROP VIEW v SETTINGS max_table_size_to_drop = 1; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
INSERT INTO source VALUES (3);
SELECT 'after DROP VIEW', groupArray(n) FROM (SELECT n FROM v ORDER BY n);

-- A view below the limit goes together with its inner table. It is empty, and `v` stays, because the merge gate compares the tables with the
-- object storage after the test, and the objects of a table that was dropped with rows are still there then.
CREATE MATERIALIZED VIEW empty ENGINE = SharedMergeTree ORDER BY n SETTINGS storage_policy = 's3_cache' AS SELECT n FROM source;
SELECT 'tables', count() FROM system.tables WHERE database = currentDatabase();
DROP TABLE empty SETTINGS max_table_size_to_drop = 1;
SELECT 'tables', count() FROM system.tables WHERE database = currentDatabase();
