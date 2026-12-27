-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A query with `apply_mutations_on_fly` applies commands with `IN PARTITION` too, and only in the partitions that they name.
-- The table is not dropped at the end: the merge gate compares it with the object storage after the test.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, select_sequential_consistency = 1;

DROP TABLE IF EXISTS t_in_partition SYNC;

CREATE TABLE t_in_partition (p UInt8, i UInt64, s String)
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t_in_partition', '1') PARTITION BY p ORDER BY i
SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1;

INSERT INTO t_in_partition VALUES (0, 0, 'a'), (0, 1, 'b'), (1, 0, 'c'), (1, 1, 'd'), (2, 0, 'e'), (2, 1, 'f');

SET mutations_sync = 0;
ALTER TABLE t_in_partition UPDATE s = concat(s, 'x') IN PARTITION 0 WHERE 1;
ALTER TABLE t_in_partition DELETE IN PARTITION ID '1' WHERE i = 0;
-- An expression is replaced with the partition that it names.
ALTER TABLE t_in_partition UPDATE s = concat(s, 'y') IN PARTITION tuple(1 + 1) WHERE i = 1;
ALTER TABLE t_in_partition UPDATE s = concat(s, 'z') WHERE i = 1;

SELECT 'before the mutations', * FROM t_in_partition ORDER BY p, i SETTINGS apply_mutations_on_fly = 0;
SELECT 'on the fly', * FROM t_in_partition ORDER BY p, i SETTINGS apply_mutations_on_fly = 1;

-- Now the mutations are not read from the log but from their list.
DETACH TABLE t_in_partition SYNC;
ATTACH TABLE t_in_partition;
SELECT 'after an attach', * FROM t_in_partition ORDER BY p, i SETTINGS apply_mutations_on_fly = 1;

ALTER TABLE t_in_partition MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
-- `WHERE 0` would affect no partition, and then there is nothing to wait for.
ALTER TABLE t_in_partition DELETE WHERE i = 100 SETTINGS mutations_sync = 2;
SELECT 'done', * FROM t_in_partition ORDER BY p, i SETTINGS apply_mutations_on_fly = 0;

SYSTEM STOP MERGES t_in_partition;
