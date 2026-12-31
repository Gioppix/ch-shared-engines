-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- The database refuses a definition by which a table depends on itself. An `ALTER` has to find that out before its commit. Otherwise it would wait for
-- ever, and so would every later one.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, max_execution_time = 60;

CREATE TABLE t1 (key UInt64, value UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/cyclic', '1') ORDER BY key
SETTINGS storage_policy = 's3_cache';
INSERT INTO t1 VALUES (1, 10);
CREATE DICTIONARY d (key UInt64, value UInt64) PRIMARY KEY key SOURCE(CLICKHOUSE(TABLE 't1')) LIFETIME(0) LAYOUT(FLAT());

ALTER TABLE t1 ADD COLUMN c UInt64 DEFAULT dictGet('d', 'value', key); -- { serverError INFINITE_LOOP }
-- With a mutation.
ALTER TABLE t1 ADD COLUMN c UInt64 DEFAULT dictGet('d', 'value', key), MODIFY COLUMN value UInt32; -- { serverError INFINITE_LOOP }

-- A new replica takes the structure from Keeper.
CREATE TABLE t2 (key UInt64, value UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/cyclic', '2') ORDER BY key
SETTINGS storage_policy = 's3_cache';
SELECT table, groupArray(name || ' ' || type) FROM (SELECT * FROM system.columns WHERE database = currentDatabase() AND table IN ('t1', 't2') ORDER BY table, position) GROUP BY table ORDER BY table;

ALTER TABLE t1 ADD COLUMN c UInt64 DEFAULT 5;
SELECT create_table_query LIKE '%`c` UInt64 DEFAULT 5%' FROM system.tables WHERE database = currentDatabase() AND name = 't1';
SELECT * FROM t1;

-- Another table may depend on the dictionary.
CREATE TABLE t3 (key UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/not_cyclic', '1') ORDER BY key SETTINGS storage_policy = 's3_cache';
INSERT INTO t3 VALUES (1);
ALTER TABLE t3 ADD COLUMN c UInt64 DEFAULT dictGet('d', 'value', key);
SELECT * FROM t3;
