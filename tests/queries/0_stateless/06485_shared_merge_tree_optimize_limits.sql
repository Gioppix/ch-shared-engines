-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- `OPTIMIZE` without a partition has the same limits as merges in the background, because a merge of many small parts can need more
-- memory than the server has. Whoever names a partition wants all of its parts to be merged. This is the same in `MergeTree`.
-- The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, optimize_throw_if_noop = 1;
-- One part for each row.
SET max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0, max_insert_threads = 1;

CREATE TABLE simple (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/simple', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
    merge_memory_estimate_per_source_part_column = 1000000000000, merge_selector_algorithm = 'Simple';
CREATE TABLE stochastic (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/stochastic', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
    merge_memory_estimate_per_source_part_column = 1000000000000, merge_selector_algorithm = 'StochasticSimple';
CREATE TABLE no_merges (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/no_merges', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
    max_bytes_to_merge_at_max_space_in_pool = 0;
INSERT INTO simple SELECT number FROM numbers(6);
INSERT INTO stochastic SELECT number FROM numbers(6);
INSERT INTO no_merges SELECT number FROM numbers(6);

SELECT 'the memory allows two parts';
OPTIMIZE TABLE simple;
OPTIMIZE TABLE stochastic;
SELECT table, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

SELECT 'a limit of 0 bytes allows no merge';
OPTIMIZE TABLE no_merges; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

SELECT 'with a partition there is no limit';
OPTIMIZE TABLE simple PARTITION tuple();
OPTIMIZE TABLE stochastic PARTITION tuple();
OPTIMIZE TABLE no_merges PARTITION tuple();
SELECT table, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;
SELECT count(), sum(k) FROM simple;
SELECT count(), sum(k) FROM stochastic;
SELECT count(), sum(k) FROM no_merges;
