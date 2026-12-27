-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- These statements would write parts outside of the directories that a `SharedMergeTree` table has registered for new parts, or read
-- only those of its parts that this server has opened.

CREATE TABLE shared (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06512', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE same_disk (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE other_disk (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 'default';
CREATE TABLE replicated (k UInt64, v String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06512_replicated', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
INSERT INTO shared SELECT number, 'shared' FROM numbers(3);
INSERT INTO shared SELECT number, 'shared' FROM numbers(3, 3);
INSERT INTO same_disk VALUES (100, 'own');
INSERT INTO other_disk VALUES (100, 'own');
INSERT INTO replicated VALUES (100, 'own');

SELECT '-- refused';
OPTIMIZE TABLE shared DRY RUN PARTS 'all_0_0_0', 'all_1_1_0'; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE same_disk ATTACH PARTITION ID 'all' FROM shared; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE same_disk REPLACE PARTITION ID 'all' FROM shared; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE other_disk ATTACH PARTITION ID 'all' FROM shared; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE other_disk REPLACE PARTITION ID 'all' FROM shared; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE replicated ATTACH PARTITION ID 'all' FROM shared; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE replicated REPLACE PARTITION ID 'all' FROM shared; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE same_disk MOVE PARTITION ID 'all' TO TABLE shared; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE cloned CLONE AS shared ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE cloned CLONE AS shared ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 'default'; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE cloned CLONE AS same_disk ENGINE = SharedMergeTree('/clickhouse/tables/{database}/06512_cloned', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'; -- { serverError NOT_IMPLEMENTED }

SELECT '-- nothing has changed';
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'cloned';
SELECT count(), sum(k) FROM shared;
SELECT * FROM same_disk;
SELECT * FROM other_disk;
SELECT * FROM replicated;

-- The other table stays. The merge gate compares it with the object storage after the test, and there nothing else may be left.
DROP TABLE same_disk SYNC;
DROP TABLE replicated SYNC;
-- Their objects are deleted in the background, and `SYNC` does not wait for that.
SYSTEM WAIT BLOBS CLEANUP 's3_cache';
