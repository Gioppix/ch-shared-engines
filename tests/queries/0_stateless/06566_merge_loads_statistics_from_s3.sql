-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: toggles a server-global failpoint.
-- Tag no-fasttest: needs S3

-- A merge loads the statistics of its source parts on remote disks ahead, only some of them at a time. The result must be the same as on a
-- local disk, with more parts than are loaded at once, and also if a part in between has no statistics. An error while they are loaded
-- must fail the merge, and the next merge must work.
SET allow_statistics = 1, max_insert_threads = 1, max_block_size = 100, max_insert_block_size = 100, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1;

SYSTEM DISABLE FAILPOINT merge_tree_load_statistics_throw;
DROP TABLE IF EXISTS tab_local;
DROP TABLE IF EXISTS tab_full;
DROP TABLE IF EXISTS tab_packed;

CREATE TABLE tab_local (k UInt64, a UInt64 STATISTICS(minmax, uniq), b String STATISTICS(uniq))
ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 'default', auto_statistics_types = '', min_bytes_for_full_part_storage = 0;

CREATE TABLE tab_full (k UInt64, a UInt64 STATISTICS(minmax, uniq), b String STATISTICS(uniq))
ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_cache', auto_statistics_types = '', min_bytes_for_full_part_storage = 0;

CREATE TABLE tab_packed (k UInt64, a UInt64 STATISTICS(minmax, uniq), b String STATISTICS(uniq))
ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_cache', auto_statistics_types = '', min_bytes_for_full_part_storage = '1G';

SYSTEM STOP MERGES tab_local;
SYSTEM STOP MERGES tab_full;
SYSTEM STOP MERGES tab_packed;

INSERT INTO tab_local SELECT number, number * 7, toString(number % 300) FROM numbers(2000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO tab_local SELECT number + 2000, 100000, 'x' FROM numbers(100) SETTINGS materialize_statistics_on_insert = 0;
INSERT INTO tab_local SELECT number + 3000, number * 7, toString(number % 300) FROM numbers(2000) SETTINGS materialize_statistics_on_insert = 1;

INSERT INTO tab_full SELECT number, number * 7, toString(number % 300) FROM numbers(2000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO tab_full SELECT number + 2000, 100000, 'x' FROM numbers(100) SETTINGS materialize_statistics_on_insert = 0;
INSERT INTO tab_full SELECT number + 3000, number * 7, toString(number % 300) FROM numbers(2000) SETTINGS materialize_statistics_on_insert = 1;

INSERT INTO tab_packed SELECT number, number * 7, toString(number % 300) FROM numbers(2000) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO tab_packed SELECT number + 2000, 100000, 'x' FROM numbers(100) SETTINGS materialize_statistics_on_insert = 0;
INSERT INTO tab_packed SELECT number + 3000, number * 7, toString(number % 300) FROM numbers(2000) SETTINGS materialize_statistics_on_insert = 1;

SELECT table, any(part_storage_type), count() AS parts
FROM system.parts
WHERE database = currentDatabase() AND table LIKE 'tab_%' AND active
GROUP BY table
ORDER BY table;

SYSTEM START MERGES tab_local;
SYSTEM START MERGES tab_full;
SYSTEM START MERGES tab_packed;

SYSTEM ENABLE FAILPOINT merge_tree_load_statistics_throw;
OPTIMIZE TABLE tab_full FINAL SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_READ_ALL_DATA }
OPTIMIZE TABLE tab_packed FINAL SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_READ_ALL_DATA }
SYSTEM DISABLE FAILPOINT merge_tree_load_statistics_throw;

OPTIMIZE TABLE tab_local FINAL;
OPTIMIZE TABLE tab_full FINAL;
OPTIMIZE TABLE tab_packed FINAL;

SELECT table, column, statistics, estimates.min, estimates.max, estimates.cardinality
FROM system.parts_columns
WHERE database = currentDatabase() AND table LIKE 'tab_%' AND active
ORDER BY column, table;

SELECT count(), sum(a), uniqExact(b) FROM tab_full;
SELECT count(), sum(a), uniqExact(b) FROM tab_packed;

DROP TABLE tab_local;
DROP TABLE tab_full;
DROP TABLE tab_packed;
