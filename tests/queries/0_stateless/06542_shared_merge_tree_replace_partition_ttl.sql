-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A copied part keeps the times at which its rows expire. With another TTL, the table would delete the rows by the TTL of the source.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, select_sequential_consistency = 1;

CREATE TABLE source (d DateTime, k UInt64, s String) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 SECOND;
CREATE TABLE source_of_column (d DateTime, k UInt64, s String TTL d + INTERVAL 1 SECOND) ENGINE = MergeTree ORDER BY k;
CREATE TABLE source_without (d DateTime, k UInt64, s String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE same (d DateTime, k UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/same', '1') ORDER BY k
    TTL (d + INTERVAL 1 SECOND) SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;
CREATE TABLE t (d DateTime, k UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k
    TTL d + INTERVAL 50 YEAR SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;
SYSTEM STOP MERGES source;
SYSTEM STOP MERGES source_of_column;
INSERT INTO source SELECT now(), number, 'a' FROM numbers(10);
INSERT INTO source_of_column SELECT now(), number, 'a' FROM numbers(10);
INSERT INTO source_without SELECT now(), number, 'a' FROM numbers(10);

ALTER TABLE same ATTACH PARTITION tuple() FROM source;
SELECT 'same TTL', count() FROM same;

ALTER TABLE t ATTACH PARTITION tuple() FROM source; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t REPLACE PARTITION tuple() FROM source; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ATTACH PARTITION tuple() FROM source_of_column; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ATTACH PARTITION tuple() FROM source_without; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ATTACH PARTITION tuple() FROM same; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ATTACH PARTITION ALL FROM source; -- { serverError BAD_ARGUMENTS }
ALTER TABLE same MOVE PARTITION tuple() TO TABLE t; -- { serverError BAD_ARGUMENTS }
SELECT 'not moved', count() FROM same;

-- This is what they are told to do. The rows are still there after a merge.
INSERT INTO t SELECT * FROM source;
SELECT sleep(2) FORMAT Null;
OPTIMIZE TABLE t FINAL;
SELECT 'another TTL', count() FROM t;

-- The audit after the tests knows only `SharedMergeTree`.
DROP TABLE source SYNC;
DROP TABLE source_of_column SYNC;
DROP TABLE source_without SYNC;
