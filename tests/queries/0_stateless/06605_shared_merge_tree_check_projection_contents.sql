-- Tags: zookeeper, no-parallel, no-fasttest
-- no-parallel: the failpoint changes the projections that every query of the server calculates
-- no-fasttest: needs S3

-- With `check_query_verify_projection_deleted_rows`, `CHECK TABLE` finds projections that still have the rows of a lightweight `DELETE`,
-- as older versions wrote them. The failpoint makes such parts.

SET send_logs_level = 'fatal'; -- The check logs an error for each part that does not pass.
SET insert_keeper_fault_injection_probability = 0, async_insert = 0, enable_parallel_replicas = 0;
SET mutations_sync = 2, lightweight_deletes_sync = 2;
SET check_query_single_value_result = 1;
SET optimize_use_projections = 1;

CREATE TABLE r1 (k UInt64, g UInt32, v UInt64, PROJECTION p_count (SELECT g, sum(v), count() GROUP BY g), PROJECTION p_where (SELECT k, g, v WHERE g = 2 ORDER BY v))
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/check', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128;
CREATE TABLE r2 AS r1
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/check', '2') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 0, lightweight_mutation_projection_mode = 'rebuild', index_granularity = 128;

INSERT INTO r1 SELECT number, number % 4, number FROM numbers(1000);
SYSTEM ENABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
DELETE FROM r1 WHERE k % 3 = 0;
SYSTEM DISABLE FAILPOINT projection_calculation_ignore_lightweight_delete_mask;
SYSTEM SYNC REPLICA r2;

SELECT 'the projection has the deleted rows';
SELECT sum(c) FROM (SELECT g, count() AS c FROM r1 GROUP BY g);
SELECT sum(c) FROM (SELECT g, count() AS c FROM r1 GROUP BY g) SETTINGS optimize_use_projections = 0;

SELECT 'check without the setting, and with it';
CHECK TABLE r1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 'r1' AND active ORDER BY name;
CHECK TABLE r1 SETTINGS check_query_verify_projection_deleted_rows = 1;
SELECT name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table = 'r1' AND active ORDER BY name;
SELECT sum(c) FROM (SELECT g, count() AS c FROM r1 GROUP BY g);

SELECT 'each replica marks them for itself';
SELECT sum(c) FROM (SELECT g, count() AS c FROM r2 GROUP BY g);
CHECK TABLE r2 SETTINGS check_query_verify_projection_deleted_rows = 1;
SELECT sum(c) FROM (SELECT g, count() AS c FROM r2 GROUP BY g);

SELECT 'a merge rebuilds them';
OPTIMIZE TABLE r1 FINAL SETTINGS optimize_throw_if_noop = 1;
SYSTEM SYNC REPLICA r2;
CHECK TABLE r1 SETTINGS check_query_verify_projection_deleted_rows = 1;
CHECK TABLE r2 SETTINGS check_query_verify_projection_deleted_rows = 1;
SELECT table, name, is_broken FROM system.projection_parts WHERE database = currentDatabase() AND table IN ('r1', 'r2') AND active ORDER BY table, name;
SELECT sum(c) FROM (SELECT g, count() AS c FROM r2 GROUP BY g);
