-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A change of a type to `Nullable`, or of a `Variant` that gets more types, needs no rewrite. The mutation of `SharedMergeTree` rewrote a packed
-- part nevertheless, because it always wanted to drop the automatic index of the column, also if the part has none.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, mutations_sync = 2, alter_sync = 2;

CREATE TABLE t_packed (k UInt64, n UInt64, s String, v Variant(UInt64, String), INDEX i n TYPE minmax, INDEX b s TYPE bloom_filter)
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/packed', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', index_granularity = 10, min_bytes_for_full_part_storage = '1G', auto_statistics_types = '',
    add_minmax_index_for_numeric_columns = 0, ratio_of_defaults_for_sparse_serialization = 1;
CREATE TABLE t_full AS t_packed ENGINE = SharedMergeTree('/clickhouse/tables/{database}/full', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', index_granularity = 10, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, auto_statistics_types = '',
    add_minmax_index_for_numeric_columns = 0, ratio_of_defaults_for_sparse_serialization = 1;
-- This one has the automatic index, which has to go.
CREATE TABLE t_automatic (k UInt64, n UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/automatic', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', index_granularity = 10, min_bytes_for_full_part_storage = '1G', auto_statistics_types = '',
    add_minmax_index_for_numeric_columns = 1, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_packed SELECT number, number, 'foo' || toString(number), number FROM numbers(100);
INSERT INTO t_full SELECT number, number, 'foo' || toString(number), number FROM numbers(100);
INSERT INTO t_automatic SELECT number, number FROM numbers(100);

ALTER TABLE t_packed MODIFY COLUMN n Nullable(UInt64);
ALTER TABLE t_packed MODIFY COLUMN s Nullable(String);
ALTER TABLE t_packed MODIFY COLUMN v Variant(UInt64, String, Date);
ALTER TABLE t_full MODIFY COLUMN n Nullable(UInt64);
ALTER TABLE t_full MODIFY COLUMN s Nullable(String);
ALTER TABLE t_full MODIFY COLUMN v Variant(UInt64, String, Date);
ALTER TABLE t_automatic MODIFY COLUMN n Nullable(UInt64);

SELECT 'rows that the mutations have read';
SYSTEM FLUSH LOGS part_log;
SELECT table, count(), sum(read_rows) FROM system.part_log
WHERE event_date >= yesterday() AND database = currentDatabase() AND event_type = 'MutatePart' AND error = 0
GROUP BY table ORDER BY table;

SELECT 'with the files of the old types';
SELECT count(), countIf(n = 55), countIf(s = 'foo55'), countIf(v.UInt64 = 55), toTypeName(any(n)), toTypeName(any(s)) FROM t_packed;
SELECT count(), countIf(n = 55), countIf(s = 'foo55'), countIf(v.UInt64 = 55), toTypeName(any(n)), toTypeName(any(s)) FROM t_full;
SELECT k FROM t_packed WHERE n = 55;
SELECT k FROM t_packed WHERE s = 'foo55';
SELECT count() FROM t_packed WHERE n IS NULL;
SELECT k FROM t_automatic WHERE n = 55;
SELECT count() FROM t_automatic WHERE n IS NULL;

SELECT 'after a start, when the mutations are not needed any more';
SYSTEM RESTART REPLICA t_packed;
SYSTEM RESTART REPLICA t_full;
SELECT k FROM t_packed WHERE n = 55;
SELECT k FROM t_packed WHERE s = 'foo55';
SELECT k FROM t_packed WHERE v = 55::UInt64::Variant(UInt64, String, Date);
SELECT count() FROM t_packed WHERE n IS NULL;
SELECT k FROM t_full WHERE n = 55;
SELECT count() FROM t_full WHERE s IS NULL;

SELECT 'together with parts that have the new types';
INSERT INTO t_packed SELECT number + 100, NULL, NULL, toDate('2026-12-31') FROM numbers(10);
INSERT INTO t_automatic SELECT number + 100, NULL FROM numbers(10);
SELECT count(), countIf(n IS NULL), countIf(s IS NULL), countIf(v.Date = '2026-12-31') FROM t_packed;
OPTIMIZE TABLE t_packed FINAL;
OPTIMIZE TABLE t_automatic FINAL;
SELECT count() FROM t_packed WHERE n IS NULL;
SELECT count() FROM t_automatic WHERE n IS NULL;
SELECT k FROM t_packed WHERE n = 55;
SELECT sum(k), sum(n), uniqExact(s), sum(v.UInt64) FROM t_packed;

-- The clone has the version of the `ALTER`, so its partition can be detached and attached again.
SELECT 'detached and attached';
ALTER TABLE t_full DETACH PARTITION tuple();
ALTER TABLE t_full ATTACH PARTITION tuple();
SELECT count(), sum(n), countIf(v.UInt64 = 55) FROM t_full;
