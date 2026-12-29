-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A query that reads a part for the first time loads the marks of its columns together with the primary index, and not after it. So the
-- readers find them in the cache.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, enable_parallel_replicas = 0, use_query_condition_cache = 0, use_skip_indexes = 0;
SET load_marks_asynchronously = 1, load_primary_index_asynchronously = 1, optimize_move_to_prewhere = 1, use_statistics = 1, optimize_use_projections = 1;

CREATE TABLE t (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE conditions (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/conditions', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, auto_statistics_types = 'minmax, uniq';
CREATE TABLE projections (k UInt64, v UInt64, s String, PROJECTION pv (SELECT * ORDER BY v), PROJECTION ps (SELECT * ORDER BY s)) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/projections', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE explained (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/explained', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE without (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/without', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE many (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/many', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, auto_statistics_types = '';
CREATE TABLE pairs (p UInt8, k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/pairs', '1') PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE plain (k UInt64, v UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
    use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0;
SYSTEM STOP MERGES plain;

INSERT INTO t SELECT number, number * 2, toString(number) FROM numbers(1000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO conditions SELECT number, number * 2, toString(number) FROM numbers(1000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO projections SELECT number, number * 2, toString(number) FROM numbers(1000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO explained SELECT number, number * 2, toString(number) FROM numbers(1000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO without SELECT number, number * 2, toString(number) FROM numbers(1000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO plain SELECT number, number * 2, toString(number) FROM numbers(1000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO t SELECT number + 10000, number, 'another part' FROM numbers(1000);
INSERT INTO pairs SELECT number % 10, number, number, toString(number) FROM numbers(10000);
INSERT INTO pairs SELECT number % 10, number + 5000, number, toString(number) FROM numbers(10000, 10000);
INSERT INTO many SELECT number, number, toString(number) FROM numbers(800)
    SETTINGS max_block_size = 100, max_insert_block_size = 100, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_insert_threads = 1;

SYSTEM UNLOAD PRIMARY KEY t;
SYSTEM UNLOAD PRIMARY KEY conditions;
SYSTEM UNLOAD PRIMARY KEY projections;
SYSTEM UNLOAD PRIMARY KEY explained;
SYSTEM UNLOAD PRIMARY KEY without;
SYSTEM UNLOAD PRIMARY KEY plain;
SYSTEM UNLOAD PRIMARY KEY many;
SYSTEM UNLOAD PRIMARY KEY pairs;

SELECT * FROM t WHERE k = 555 SETTINGS log_comment = '1 with the primary index';
-- With several conditions, the primary index is needed earlier, to decide whether it is worth it to load statistics.
SELECT * FROM conditions WHERE k = 555 AND v < 5000 AND s != 'x' SETTINGS log_comment = '2 several conditions';
-- Projections that are only compared do not load marks.
SELECT * FROM projections WHERE k = 555 AND v < 5000 AND s != 'x' SETTINGS log_comment = '3 projections';
SELECT * FROM without WHERE k = 555 SETTINGS log_comment = '4 the setting is off', load_primary_index_asynchronously = 0;
SELECT * FROM plain WHERE k = 555 SETTINGS log_comment = '5 another engine';
SELECT count() > 0 FROM (EXPLAIN indexes = 1 SELECT * FROM explained WHERE k = 555) SETTINGS log_comment = '6 explain';

-- Eight parts have too many files, and here nobody would need them.
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'many' AND active;
SELECT * FROM many WHERE k = 1000000 SETTINGS log_comment = '8 many parts';

-- With several parts, threads load the primary indexes. The marks must not wait for them. Each partition has two parts that nobody has read.
SELECT * FROM pairs WHERE p = 0 AND k = 5550 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 1 AND k = 5551 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 2 AND k = 5552 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 3 AND k = 5553 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 4 AND k = 5554 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 5 AND k = 5555 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 6 AND k = 5556 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 7 AND k = 5557 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 8 AND k = 5558 SETTINGS log_comment = 'several parts';
SELECT * FROM pairs WHERE p = 9 AND k = 5559 SETTINGS log_comment = 'several parts';

-- The primary index is in memory, so nothing is loaded together with it. The marks of the first query are still in the cache.
SELECT * FROM t WHERE k = 777 SETTINGS log_comment = '7 the second query';
SELECT count(), sum(v), max(s) FROM t WHERE k >= 0;

SYSTEM FLUSH LOGS query_log;

-- A part has at least three files with marks. If the analysis ends before a file was requested, the loader is cancelled, and the reader loads the
-- file.
SELECT
    log_comment,
    ProfileEvents['LoadedMarksFiles'] >= 3 AS loads_marks,
    ProfileEvents['MarksTasksFromCache'] + ProfileEvents['LoadingMarksTasksCanceled'] >= 3 AS readers_find_marks_in_cache
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment LIKE '_ %'
ORDER BY log_comment;

-- These tables have the same columns and one part. So each query loads each file once, no matter who does it, and no file of a projection.
SELECT count(), uniqExact(ProfileEvents['LoadedMarksFiles'])
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND log_comment IN ('2 several conditions', '3 projections', '4 the setting is off', '5 another engine');

-- One of the two parts has the row, and five files with marks. The other one is excluded by its primary index, but that is not known in time.
SELECT count(), countIf(ProfileEvents['LoadedMarksFiles'] + ProfileEvents['LoadingMarksTasksCanceled'] >= 6)
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = 'several parts';

-- The audit after the tests knows only `SharedMergeTree`.
DROP TABLE plain SYNC;
