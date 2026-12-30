-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, insert_deduplicate = 1;

CREATE TABLE t (day Date, kind String, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1')
PARTITION BY (day, kind) ORDER BY v SETTINGS storage_policy = 's3_cache';

INSERT INTO t VALUES ('2026-12-30', 'a', 1), ('2026-12-31', 'b', 2);
INSERT INTO t VALUES ('2026-12-30', 'a', 1), ('2026-12-31', 'b', 2);
SELECT count() FROM t;

SYSTEM FLUSH LOGS part_log;

-- The row of the duplicate names the same partition as the one of the part.
SELECT partition, errorCodeToName(error) AS name, uniqExact(partition_id), sum(rows) FROM system.part_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND database = currentDatabase() AND table = 't' AND event_type = 'NewPart'
GROUP BY partition, name ORDER BY partition, name;
