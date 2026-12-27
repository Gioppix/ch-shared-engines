-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A mutation that changes no row takes over the archive of a packed part as it is, also with `always_use_copy_instead_of_hardlinks`.
-- The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, select_sequential_consistency = 1, mutations_sync = 2;

DROP TABLE IF EXISTS packed SYNC;
DROP TABLE IF EXISTS full SYNC;

CREATE TABLE packed (id UInt64, s String, v UInt64, PROJECTION p (SELECT id, v ORDER BY v))
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/packed', '1') ORDER BY id
SETTINGS storage_policy = 's3_cache', always_use_copy_instead_of_hardlinks = 1, max_bytes_to_buffer_for_packed_part = 65536,
    min_bytes_for_full_part_storage = '100G', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE full (id UInt64, s String, v UInt64, PROJECTION p (SELECT id, v ORDER BY v))
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/full', '1') ORDER BY id
SETTINGS storage_policy = 's3_cache', always_use_copy_instead_of_hardlinks = 1,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO packed SELECT number, toString(sipHash64(number)), number FROM numbers(100000);
INSERT INTO full SELECT number, toString(sipHash64(number)), number FROM numbers(1000);

ALTER TABLE packed UPDATE s = 'x' WHERE id >= 100000;
ALTER TABLE full UPDATE s = 'x' WHERE id >= 100000;
SELECT 'no row', count(), sum(cityHash64(id, s, v)) = (SELECT sum(cityHash64(number, toString(sipHash64(number)), number)) FROM numbers(100000)) FROM packed;
SELECT 'no row', count(), sum(cityHash64(id, s, v)) = (SELECT sum(cityHash64(number, toString(sipHash64(number)), number)) FROM numbers(1000)) FROM full;

ALTER TABLE packed UPDATE s = 'x' WHERE id < 10;
ALTER TABLE full UPDATE s = 'x' WHERE id < 10;
SELECT 'some rows', count(), countIf(s = 'x'), sum(v) FROM packed;
SELECT 'some rows', count(), countIf(s = 'x'), sum(v) FROM full;

-- From the object storage and not from the memory of the server that has written the parts.
DETACH TABLE packed SYNC;
ATTACH TABLE packed;
DETACH TABLE full SYNC;
ATTACH TABLE full;
SELECT 'attached', count(), countIf(s = 'x'), sum(v) FROM packed;
SELECT 'attached', count(), countIf(s = 'x'), sum(v) FROM full;
SELECT 'mutations', table, count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() GROUP BY table ORDER BY table;

SYSTEM STOP MERGES packed;
SYSTEM STOP MERGES full;
