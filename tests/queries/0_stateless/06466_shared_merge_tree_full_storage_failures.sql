-- Tags: zookeeper, no-fasttest, no-parallel
-- no-fasttest: needs S3
-- no-parallel: uses failpoints

-- A part with full storage is not committed if its manifest or one of its objects is not in the object storage.
-- The table is not dropped at the end: the merge gate compares it with the object storage after the test. It finds an object that
-- a failed insert or merge has left behind.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0;

CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage_on_object_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t SELECT number FROM numbers(10);

SELECT 'an insert';
SYSTEM ENABLE FAILPOINT smt_write_manifest_fail;
INSERT INTO t SELECT number FROM numbers(10, 10); -- { serverError FAULT_INJECTED }
SYSTEM ENABLE FAILPOINT smt_lose_part_object;
INSERT INTO t SELECT number FROM numbers(10, 10); -- { serverError CORRUPTED_DATA }
SYSTEM DISABLE FAILPOINT smt_lose_part_object;
SELECT count() FROM t;
INSERT INTO t SELECT number FROM numbers(10, 10);
SELECT count() FROM t;

SELECT 'a merge';
SYSTEM ENABLE FAILPOINT smt_write_manifest_fail;
OPTIMIZE TABLE t SETTINGS optimize_throw_if_noop = 1; -- { serverError FAULT_INJECTED }
SELECT count(), uniqExact(_part) FROM t;
OPTIMIZE TABLE t SETTINGS optimize_throw_if_noop = 1;
SELECT count(), uniqExact(_part) FROM t;
