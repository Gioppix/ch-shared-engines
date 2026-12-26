-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- `OPTIMIZE` of a `SharedMergeTree` merges the parts for all replicas.

-- The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

-- With this setting, an insert would create parts of the level 1.
SET optimize_on_insert = 0;
-- With these, a part could get another name.
SET insert_keeper_fault_injection_probability = 0, async_insert = 0;

CREATE TABLE r1 (p UInt8, k UInt64, v String) ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{database}/t', '1')
PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE r2 (p UInt8, k UInt64, v String) ENGINE = SharedReplacingMergeTree('/clickhouse/tables/{database}/t', '2')
PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;

SELECT 'nothing to merge';
OPTIMIZE TABLE r1;
OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }
INSERT INTO r1 VALUES (1, 1, 'a'), (1, 2, 'a');
OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1; -- { serverError CANNOT_ASSIGN_OPTIMIZE }

SELECT 'parts of both replicas';
INSERT INTO r1 VALUES (1, 2, 'b'), (1, 3, 'b');
SYSTEM SYNC REPLICA r2;
INSERT INTO r2 VALUES (1, 3, 'c'), (1, 4, 'c');
INSERT INTO r2 VALUES (2, 1, 'd');
INSERT INTO r2 VALUES (2, 1, 'e');
SYSTEM SYNC REPLICA r1;
SELECT _part, k, v FROM r1 ORDER BY _part, k;

SELECT 'without a partition, the one with the most parts';
OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1;
SELECT _part, k, v FROM r1 ORDER BY _part, k;
SYSTEM SYNC REPLICA r2;
SELECT _part, k, v FROM r2 ORDER BY _part, k;

SELECT 'a partition, on the other replica';
OPTIMIZE TABLE r2 PARTITION 2 SETTINGS optimize_throw_if_noop = 1;
SELECT _part, k, v FROM r2 WHERE p = 2 ORDER BY _part, k;
SYSTEM SYNC REPLICA r1;
SELECT _part, k, v FROM r1 WHERE p = 2 ORDER BY _part, k;

SELECT 'a merged part is merged again';
INSERT INTO r1 VALUES (1, 1, 'f');
OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1;
SELECT _part, k, v FROM r1 WHERE p = 1 ORDER BY _part, k;

SELECT 'a new process reads the result';
DETACH TABLE r2;
ATTACH TABLE r2;
SELECT _part, k, v FROM r2 ORDER BY _part, k;
CHECK TABLE r2 SETTINGS check_query_single_value_result = 1;

SELECT 'not supported yet';
OPTIMIZE TABLE r1 FINAL; -- { serverError NOT_IMPLEMENTED }
OPTIMIZE TABLE r1 DEDUPLICATE; -- { serverError NOT_IMPLEMENTED }
