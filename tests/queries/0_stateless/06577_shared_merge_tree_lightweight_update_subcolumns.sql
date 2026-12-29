-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- A lightweight update of a column of which an index or a TTL reads only a subcolumn.

SET enable_lightweight_update = 1, mutations_sync = 2;

CREATE TABLE t (k UInt64, a Array(UInt64), t Tuple(x UInt64, y UInt64), INDEX i1 a.size0 TYPE minmax GRANULARITY 1, INDEX i2 t.x TYPE minmax GRANULARITY 1)
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/t', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', index_granularity = 8, min_bytes_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1,
    max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO t SELECT number, [1], (1, 1) FROM numbers(100);
UPDATE t SET a = [1, 2, 3], t = (7, 7) WHERE k < 50;

SELECT 'before it is applied';
SELECT count() FROM t WHERE a.size0 = 3;
SELECT count() FROM t WHERE t.x = 7;

SELECT 'applied by a mutation';
ALTER TABLE t APPLY PATCHES;
SELECT count() FROM t WHERE a.size0 = 3 SETTINGS apply_patch_parts = 0;
SELECT count() FROM t WHERE t.x = 7 SETTINGS apply_patch_parts = 0;

SELECT 'applied by a merge';
UPDATE t SET a = [1, 2, 3, 4], t = (8, 8) WHERE k < 50;
OPTIMIZE TABLE t FINAL;
SELECT count() FROM t WHERE a.size0 = 4 SETTINGS apply_patch_parts = 0;
SELECT count() FROM t WHERE t.x = 8 SETTINGS apply_patch_parts = 0, force_data_skipping_indices = 'i2';

SELECT 'a TTL';
CREATE TABLE ttl (k UInt64, t Tuple(d DateTime, y UInt64), m DateTime MATERIALIZED t.d, v UInt64)
ENGINE = SharedMergeTree('/clickhouse/tables/{database}/ttl', '1') ORDER BY k TTL t.d + INTERVAL 1 DAY
SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1;

INSERT INTO ttl SELECT number, (now(), 1), 1 FROM numbers(10);
UPDATE ttl SET t = (toDateTime('2030-01-01 00:00:00'), 2) WHERE k < 5; -- { serverError CANNOT_UPDATE_COLUMN }
UPDATE ttl SET v = 2 WHERE k < 5;
ALTER TABLE ttl UPDATE t = (toDateTime('2030-01-01 00:00:00'), 2) WHERE k < 5 SETTINGS alter_update_mode = 'heavy';
SELECT sum(v), max(m) FROM ttl;
SELECT delete_ttl_info_max > '2029-01-01' FROM system.parts WHERE database = currentDatabase() AND table = 'ttl' AND active AND partition_id = 'all';

SELECT 'a TTL that is younger than the update';
CREATE TABLE late (k UInt64, d DateTime) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/late', '1') ORDER BY k
SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    apply_patches_on_merge = 0;

INSERT INTO late SELECT number, '2020-01-01 00:00:00' FROM numbers(50);
INSERT INTO late SELECT 50 + number, '2020-01-01 00:00:00' FROM numbers(50);
UPDATE late SET d = '2100-01-01 00:00:00' WHERE k % 2;
ALTER TABLE late MODIFY TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
-- Calculates the bounds without the update.
OPTIMIZE TABLE late FINAL;
SELECT count(), countIf(d > '2099-01-01') FROM late;
ALTER TABLE late MODIFY SETTING apply_patches_on_merge = 1;
OPTIMIZE TABLE late FINAL;
SELECT delete_ttl_info_max > '2099-01-01' FROM system.parts WHERE database = currentDatabase() AND table = 'late' AND active AND partition_id = 'all';
OPTIMIZE TABLE late FINAL;
SELECT count(), countIf(d > '2099-01-01') FROM late;
