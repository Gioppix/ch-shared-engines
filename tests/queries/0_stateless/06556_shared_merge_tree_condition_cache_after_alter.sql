-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- An `ALTER` without a mutation gives the parts another value for a column that they do not have, and their names stay the same. What the
-- query condition cache knows from before does not count any more.
-- The table is not dropped at the end: the merge gate compares it with the object storage after the test.

SET use_query_condition_cache = 1, insert_keeper_fault_injection_probability = 0, async_insert = 0;

CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
SYSTEM STOP MERGES t;
INSERT INTO t SELECT number FROM numbers(3);
ALTER TABLE t ADD COLUMN x UInt64 DEFAULT 1;

SELECT count() FROM t WHERE x = 2;
SELECT count() FROM t PREWHERE x = 3;
SELECT k FROM t WHERE x = 4 ORDER BY k LIMIT 1;

ALTER TABLE t MODIFY COLUMN x DEFAULT 2;
SELECT count() FROM t WHERE x = 2;
ALTER TABLE t MODIFY COLUMN x DEFAULT 3;
SELECT count() FROM t PREWHERE x = 3;
ALTER TABLE t MODIFY COLUMN x DEFAULT 4;
SELECT k FROM t WHERE x = 4 ORDER BY k LIMIT 1;
SELECT count() FROM t WHERE x = 2;

-- If Keeper has lost an `ALTER`, the next one gets the same metadata version, but only after the table was attached again. So a table that was
-- attached begins without entries.
DETACH TABLE t;
ATTACH TABLE t;
SYSTEM STOP MERGES t;
SELECT count() FROM t WHERE x = 2 SETTINGS log_comment = '06556_after_attach';
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['QueryConditionCacheHits'] FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06556_after_attach';
