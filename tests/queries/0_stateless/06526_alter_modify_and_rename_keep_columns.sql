-- Tags: zookeeper

-- An `ALTER` that changes the type of one column and renames another one links the files of the renamed column into the new wide part. They
-- were lost if the change came first, and so were the sizes of a `Nested`, which its columns share. The queries read all values and not a sum,
-- because a sum can be answered from the statistics of the part. After `ATTACH`, a part has only what is in its files.

SET mutations_sync = 2, alter_sync = 2;

CREATE TABLE source (k UInt64, a UInt64, b UInt32, lc LowCardinality(String), `n.x` Array(UInt8), `n.y` Array(String), d String, e String) ENGINE = Memory;
INSERT INTO source SELECT number, number + 100, number + 200, toString(number % 2), range(number), arrayMap(x -> 'v' || toString(x), range(number)), 'd' || toString(number), 'e' || toString(number) FROM numbers(3);

SELECT '-- wide, the old type has a file that the new one does not have, and a dropped name is used again';
CREATE TABLE t1 AS source ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;
INSERT INTO t1 SELECT * FROM source;
ALTER TABLE t1 MODIFY COLUMN lc String, MODIFY COLUMN b UInt64, DROP COLUMN d, RENAME COLUMN a TO g, RENAME COLUMN e TO d;
DETACH TABLE t1;
ATTACH TABLE t1;
SELECT * FROM t1 ORDER BY k;
DROP TABLE t1;

SELECT '-- shared sizes, one column is dropped';
CREATE TABLE t2 AS source ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;
INSERT INTO t2 SELECT * FROM source;
ALTER TABLE t2 MODIFY COLUMN b UInt64, DROP COLUMN n.y, RENAME COLUMN n.x TO n.z, RENAME COLUMN lc TO s, RENAME COLUMN a TO lc;
DETACH TABLE t2;
ATTACH TABLE t2;
SELECT * FROM t2 ORDER BY k;
DROP TABLE t2;

SELECT '-- shared sizes, one column is cleared';
CREATE TABLE t3 AS source ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;
INSERT INTO t3 SELECT * FROM source;
ALTER TABLE t3 MODIFY COLUMN b UInt64, CLEAR COLUMN n.y, RENAME COLUMN n.x TO n.z;
DETACH TABLE t3;
ATTACH TABLE t3;
SELECT * FROM t3 ORDER BY k;
DROP TABLE t3;

SELECT '-- shared sizes, one column does not have them any more';
CREATE TABLE t4 AS source ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;
INSERT INTO t4 SELECT * FROM source;
ALTER TABLE t4 MODIFY COLUMN n.y String, MODIFY COLUMN b UInt64, RENAME COLUMN n.x TO n.z;
DETACH TABLE t4;
ATTACH TABLE t4;
SELECT * FROM t4 ORDER BY k;
DROP TABLE t4;

SELECT '-- compact';
CREATE TABLE t5 AS source ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000;
INSERT INTO t5 SELECT * FROM source;
ALTER TABLE t5 MODIFY COLUMN b UInt64, DROP COLUMN n.y, RENAME COLUMN n.x TO n.z, RENAME COLUMN a TO g;
DETACH TABLE t5;
ATTACH TABLE t5;
SELECT * FROM t5 ORDER BY k;
DROP TABLE t5;

SELECT '-- replicated';
CREATE TABLE t6 AS source ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06526', '1') ORDER BY k SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0;
INSERT INTO t6 SELECT * FROM source;
ALTER TABLE t6 MODIFY COLUMN b UInt64, DROP COLUMN n.y, RENAME COLUMN n.x TO n.z, RENAME COLUMN a TO g;
DETACH TABLE t6;
ATTACH TABLE t6;
SELECT * FROM t6 ORDER BY k;
DROP TABLE t6 SYNC;

DROP TABLE source;
