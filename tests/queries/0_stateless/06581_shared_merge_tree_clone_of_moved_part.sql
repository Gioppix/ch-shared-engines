-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- The files of a part that was moved or copied from another table have the metadata version of that table. If a mutation has nothing to do in the
-- part, the new one has the same files. Its version must still be the one of the old part in this table, otherwise the next `ALTER` seems to be
-- done in the part already.

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;

CREATE TABLE src (p UInt64, k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/src', '1') PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache';
CREATE TABLE dst (p UInt64, k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/dst', '1') PARTITION BY p ORDER BY k
SETTINGS storage_policy = 's3_cache';

ALTER TABLE src ADD COLUMN extra UInt64;
ALTER TABLE src DROP COLUMN extra;
ALTER TABLE src ADD COLUMN extra UInt64;
ALTER TABLE src DROP COLUMN extra;

INSERT INTO src SELECT number % 2, number, number FROM numbers(20);
INSERT INTO dst SELECT 2, number, number FROM numbers(10);
ALTER TABLE src MOVE PARTITION 0 TO TABLE dst;
ALTER TABLE dst ATTACH PARTITION 1 FROM src;

ALTER TABLE dst UPDATE v = 0 WHERE k = 1000 SETTINGS mutations_sync = 2;

SELECT 'before the parts have the new name';
SYSTEM STOP MERGES dst;
ALTER TABLE dst RENAME COLUMN v TO w SETTINGS alter_sync = 0, mutations_sync = 0;
SELECT p, count(), sum(w) FROM dst GROUP BY p ORDER BY p;

SELECT 'and after that';
SYSTEM START MERGES dst;
ALTER TABLE dst UPDATE w = w + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT p, count(), sum(w) FROM dst GROUP BY p ORDER BY p;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'dst' AND NOT is_done;

SYSTEM STOP MERGES src;
SYSTEM STOP MERGES dst;
