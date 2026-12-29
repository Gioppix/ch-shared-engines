-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- `FINAL`, `DEDUPLICATE`, `CLEANUP` and the choice of a partition in `OPTIMIZE` of a `SharedMergeTree`.
-- The tables are not dropped at the end: the merge gate checks them after the test.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, optimize_throw_if_noop = 1, optimize_skip_merged_partitions = 0;
SET select_sequential_consistency = 1;

SELECT '-- FINAL merges each partition, also one with a single part';
CREATE TABLE final1 (p UInt8, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/final', '1') PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE final2 AS final1 ENGINE = SharedMergeTree('/clickhouse/tables/{database}/final', '2') PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;
INSERT INTO final1 SELECT number % 5, number FROM numbers(20);
INSERT INTO final1 SELECT number % 4, number FROM numbers(20, 20);
INSERT INTO final1 SELECT number % 3, number FROM numbers(40, 20);
OPTIMIZE TABLE final2 FINAL;
SELECT partition, count(), any(name) FROM system.parts WHERE database = currentDatabase() AND table = 'final2' AND active GROUP BY partition ORDER BY partition;
SELECT count(), sum(k), uniqExact(_part) FROM final1;

SELECT '-- nothing is left to do, but FINAL does it again without the setting';
OPTIMIZE TABLE final1 FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT max(level) FROM system.parts WHERE database = currentDatabase() AND table = 'final1' AND active;
OPTIMIZE TABLE final1 PARTITION 4 FINAL;
SELECT partition, level FROM system.parts WHERE database = currentDatabase() AND table = 'final1' AND active ORDER BY partition;
OPTIMIZE TABLE final1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
OPTIMIZE TABLE final1 PARTITION 77 FINAL; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

SELECT '-- without a partition the selector chooses one that has something to merge';
INSERT INTO final1 SELECT 2, number FROM numbers(60, 20);
OPTIMIZE TABLE final2;
-- `system.parts` has the part of another replica only when it is open. A query that reads the data waits for that.
SELECT * FROM final2 FORMAT Null;
SELECT partition, count() FROM system.parts WHERE database = currentDatabase() AND table = 'final2' AND active GROUP BY partition ORDER BY partition;

SELECT '-- DEDUPLICATE';
CREATE TABLE dedup (k UInt64, v UInt64, t UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/dedup', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;
INSERT INTO dedup SELECT number, number, 1 FROM numbers(10);
INSERT INTO dedup SELECT number, number, 1 FROM numbers(10) SETTINGS insert_deduplicate = 0;
INSERT INTO dedup SELECT number, number, 2 FROM numbers(10);
OPTIMIZE TABLE dedup FINAL;
SELECT count() FROM dedup;
OPTIMIZE TABLE dedup FINAL DEDUPLICATE;
SELECT count() FROM dedup;
OPTIMIZE TABLE dedup FINAL DEDUPLICATE BY k, v;
SELECT count(), sum(k) FROM dedup;

SELECT '-- CLEANUP removes deleted rows, and the part if no other row is left';
CREATE TABLE cleanup (p UInt8, k UInt64, version UInt64, is_deleted UInt8)
ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{database}/cleanup', '1', version, is_deleted) PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, allow_experimental_replacing_merge_with_cleanup = 1;
INSERT INTO cleanup SELECT number % 2, number, 1, 0 FROM numbers(10);
INSERT INTO cleanup SELECT number % 2, number, 2, number % 2 = 1 OR number < 4 FROM numbers(10);
OPTIMIZE TABLE cleanup FINAL;
SELECT p, count(), countIf(is_deleted) FROM cleanup GROUP BY p ORDER BY p;
OPTIMIZE TABLE cleanup FINAL CLEANUP;
SELECT p, count(), countIf(is_deleted) FROM cleanup GROUP BY p ORDER BY p;
SELECT partition, rows FROM system.parts WHERE database = currentDatabase() AND table = 'cleanup' AND active;
OPTIMIZE TABLE dedup FINAL CLEANUP; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
