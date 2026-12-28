-- Tags: no-parallel, zookeeper, no-fasttest
-- no-parallel: enables a failpoint of the server
-- no-fasttest: needs S3

-- A merge loads the statistics of its source parts ahead, only some of them at a time. The result has to be the same as without that, which
-- `MergeTree` shows, also with more parts than are loaded at once and with a part in between that has no statistics. If they cannot be
-- loaded, the merge has to fail, and the next one has to work.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, allow_statistics = 1, optimize_throw_if_noop = 1;
SET max_insert_threads = 1, max_threads = 1, max_block_size = 100, max_insert_block_size = 100, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1;

SYSTEM DISABLE FAILPOINT merge_tree_load_statistics_throw;

CREATE TABLE plain (k UInt64, a UInt64 STATISTICS(minmax, uniq), b String STATISTICS(uniq))
ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 'default', auto_statistics_types = '';

CREATE TABLE full_storage (k UInt64, a UInt64 STATISTICS(minmax, uniq), b String STATISTICS(uniq))
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/full_storage', '1') ORDER BY k
SETTINGS min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = '1G', storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, auto_statistics_types = '';

CREATE TABLE packed_storage (k UInt64, a UInt64 STATISTICS(minmax, uniq), b String STATISTICS(uniq))
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/packed_storage', '1') ORDER BY k
SETTINGS min_bytes_for_full_part_storage = '1G', storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, auto_statistics_types = '';

SYSTEM STOP MERGES plain;

INSERT INTO plain SELECT number, number * 7, toString(number % 300) FROM numbers(900) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO plain SELECT number + 1000, 100000, 'x' FROM numbers(100) SETTINGS materialize_statistics_on_insert = 0;
INSERT INTO plain SELECT number + 2000, number * 7, toString(number % 300) FROM numbers(900) SETTINGS materialize_statistics_on_insert = 1;

INSERT INTO full_storage SELECT number, number * 7, toString(number % 300) FROM numbers(900) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO full_storage SELECT number + 1000, 100000, 'x' FROM numbers(100) SETTINGS materialize_statistics_on_insert = 0;
INSERT INTO full_storage SELECT number + 2000, number * 7, toString(number % 300) FROM numbers(900) SETTINGS materialize_statistics_on_insert = 1;

INSERT INTO packed_storage SELECT number, number * 7, toString(number % 300) FROM numbers(900) SETTINGS materialize_statistics_on_insert = 1;
INSERT INTO packed_storage SELECT number + 1000, 100000, 'x' FROM numbers(100) SETTINGS materialize_statistics_on_insert = 0;
INSERT INTO packed_storage SELECT number + 2000, number * 7, toString(number % 300) FROM numbers(900) SETTINGS materialize_statistics_on_insert = 1;

SELECT table, part_storage_type, count() FROM system.parts
WHERE database = currentDatabase() AND active AND table != 'plain' GROUP BY ALL ORDER BY ALL;

SYSTEM ENABLE FAILPOINT merge_tree_load_statistics_throw;
OPTIMIZE TABLE full_storage FINAL; -- { serverError CANNOT_READ_ALL_DATA }
OPTIMIZE TABLE packed_storage FINAL; -- { serverError CANNOT_READ_ALL_DATA }
SYSTEM DISABLE FAILPOINT merge_tree_load_statistics_throw;

SYSTEM START MERGES plain;
OPTIMIZE TABLE plain FINAL;
OPTIMIZE TABLE full_storage FINAL;
OPTIMIZE TABLE packed_storage FINAL;

SELECT column, table, statistics, estimates.min, estimates.max, estimates.cardinality FROM system.parts_columns
WHERE database = currentDatabase() AND active AND column IN ('a', 'b') ORDER BY ALL;

SELECT count(), sum(a), uniqExact(b) FROM full_storage;
SELECT count(), sum(a), uniqExact(b) FROM packed_storage;

-- The audit after the tests knows only `SharedMergeTree`.
DROP TABLE plain SYNC;
