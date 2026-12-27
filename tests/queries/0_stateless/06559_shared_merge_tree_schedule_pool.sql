-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- Tasks of the common pool wait for the session of a table and for the task that applies its log. So these need threads of their own,
-- otherwise the tasks that wait can take all of them, and then nothing ever goes on.
CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
INSERT INTO t VALUES (1);

SELECT DISTINCT pool, extract(log_name, '\\((.*)\\)') AS task FROM system.background_schedule_pool
WHERE database = currentDatabase() AND table = 't' AND (pool = 'shared_merge_tree' OR task IN ('SharedMergeTreeSession', 'SharedMergeTreePartsUpdater'))
ORDER BY ALL;
