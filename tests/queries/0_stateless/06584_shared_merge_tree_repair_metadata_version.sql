-- Tags: zookeeper, no-fasttest, no-parallel
-- no-fasttest: needs S3
-- no-parallel: failpoints

-- An earlier version could write a part with a metadata version above the one of the table. Such a table has to work, and the next mutation
-- or merge writes the right version.

DROP TABLE IF EXISTS r1 SYNC;
DROP TABLE IF EXISTS r2 SYNC;

CREATE TABLE r1 (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache';
CREATE TABLE r2 (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '2') ORDER BY k SETTINGS storage_policy = 's3_cache';

INSERT INTO r1 SELECT number, number FROM numbers(10);

SYSTEM ENABLE FAILPOINT smt_merge_too_high_metadata_version;
ALTER TABLE r1 UPDATE v = 0 WHERE k = 1000 SETTINGS mutations_sync = 2;
SYSTEM DISABLE FAILPOINT smt_merge_too_high_metadata_version;
SELECT 'damaged', splitByString('metadata version: ', value)[2] LIKE '100%' FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/parts';

SYSTEM STOP MERGES r1;
SYSTEM STOP MERGES r2;
ALTER TABLE r1 RENAME COLUMN v TO w SETTINGS alter_sync = 0, mutations_sync = 0;
SYSTEM SYNC REPLICA r2;

SELECT 'read from the log', sum(w) FROM r2;
DETACH TABLE r2;
ATTACH TABLE r2;
SYSTEM SYNC REPLICA r2;
SELECT 'read when the table was loaded', sum(w) FROM r2;

-- It reads the damaged part again.
SYSTEM START MERGES r2;
ALTER TABLE r2 UPDATE w = w + 1 WHERE 1 SETTINGS mutations_sync = 2;
SYSTEM SYNC REPLICA r1;
SELECT 'after the mutations', sum(w) FROM r1;
SELECT 'not done', count() FROM system.mutations WHERE database = currentDatabase() AND table = 'r1' AND NOT is_done;
SELECT 'repaired', splitByString('metadata version: ', value)[2] LIKE '1\n%' FROM system.zookeeper
WHERE path = '/clickhouse/tables/' || currentDatabase() || '/t/parts';

SYSTEM STOP MERGES r2;
