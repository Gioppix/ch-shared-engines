-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A query that reads a part for the first time loads the marks of its columns together with the primary index, and not after it. So the
-- readers find them in the cache.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, enable_parallel_replicas = 0, use_query_condition_cache = 0, use_skip_indexes = 0;
SET load_marks_asynchronously = 1, load_primary_index_asynchronously = 1;

CREATE TABLE t (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE without (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/without', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE plain (k UInt64, v UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0;
SYSTEM STOP MERGES plain;

INSERT INTO t SELECT number, number * 2, toString(number) FROM numbers(1000);
INSERT INTO t SELECT number + 10000, number, 'another part' FROM numbers(1000);
INSERT INTO without SELECT number, number * 2, toString(number) FROM numbers(1000);
INSERT INTO plain SELECT number, number * 2, toString(number) FROM numbers(1000);

SYSTEM UNLOAD PRIMARY KEY t;
SYSTEM UNLOAD PRIMARY KEY without;
SYSTEM UNLOAD PRIMARY KEY plain;

SELECT * FROM t WHERE k = 555 SETTINGS log_comment = '1 with the primary index';
SELECT * FROM without WHERE k = 555 SETTINGS log_comment = '2 the setting is off', load_primary_index_asynchronously = 0;
SELECT * FROM plain WHERE k = 555 SETTINGS log_comment = '3 another engine';

-- The primary index is in memory, so nothing is loaded together with it. The marks of the first query are still in the cache.
SELECT * FROM t WHERE k = 777 SETTINGS log_comment = '4 the second query';
SELECT count(), sum(v), max(s) FROM t WHERE k >= 0;

SYSTEM FLUSH LOGS query_log;

-- Three columns have at least three files with marks.
SELECT log_comment, ProfileEvents['LoadedMarksFiles'] >= 3 AS loads_marks, ProfileEvents['MarksTasksFromCache'] >= 3 AS readers_find_marks_in_cache
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment LIKE '_ %'
ORDER BY log_comment;

-- The audit after the tests knows only `SharedMergeTree`.
DROP TABLE plain SYNC;
