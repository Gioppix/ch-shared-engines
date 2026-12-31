-- Tags: zookeeper, no-fasttest
-- no-fasttest: needs S3

-- With `max_memory_ratio_to_activate_adaptive_write_buffer`, wide parts are written with small buffers that grow if all buffers would take a large share
-- of the memory of the server. `ReplicatedMergeTree` does not do this in merges and mutations, because its replicas compare the parts that each has made.
-- With `SharedMergeTree` one server makes the part, so the setting works there too. The buffers change the marks, so these show which ones were used:
-- 0 means that they differ from those of the table without adaptive buffers.

SET insert_keeper_fault_injection_probability = 0, async_insert = 0, mutations_sync = 2;

CREATE TABLE t_ratio (a UInt64, b UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/ratio', '1') ORDER BY a
SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    index_granularity = 8192, index_granularity_bytes = 10485760, enable_vertical_merge_algorithm = 0, min_columns_to_activate_adaptive_write_buffer = 0,
    adaptive_write_buffer_initial_size = 4096, max_compress_block_size = 1048576, min_compress_block_size = 65536,
    max_memory_ratio_to_activate_adaptive_write_buffer = 0.000000001;
CREATE TABLE t_no_ratio (a UInt64, b UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/{database}/no_ratio', '1') ORDER BY a
SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0,
    index_granularity = 8192, index_granularity_bytes = 10485760, enable_vertical_merge_algorithm = 0, min_columns_to_activate_adaptive_write_buffer = 0,
    adaptive_write_buffer_initial_size = 4096, max_compress_block_size = 1048576, min_compress_block_size = 65536,
    max_memory_ratio_to_activate_adaptive_write_buffer = 0;

SYSTEM STOP MERGES t_ratio;
SYSTEM STOP MERGES t_no_ratio;
INSERT INTO t_ratio SELECT number, number * 3, repeat('x', number % 50) FROM numbers(20000);
INSERT INTO t_ratio SELECT number + 20000, number * 5, repeat('y', number % 30) FROM numbers(20000);
INSERT INTO t_no_ratio SELECT number, number * 3, repeat('x', number % 50) FROM numbers(20000);
INSERT INTO t_no_ratio SELECT number + 20000, number * 5, repeat('y', number % 30) FROM numbers(20000);

SELECT 'insert',
    (SELECT groupArray(tuple(*)) FROM (SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_ratio, with_marks = true) ORDER BY part_name, mark_number))
    = (SELECT groupArray(tuple(*)) FROM (SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_no_ratio, with_marks = true) ORDER BY part_name, mark_number));

SYSTEM START MERGES t_ratio;
SYSTEM START MERGES t_no_ratio;
OPTIMIZE TABLE t_ratio FINAL;
OPTIMIZE TABLE t_no_ratio FINAL;

SELECT 'merge',
    (SELECT groupArray(tuple(*)) FROM (SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_ratio, with_marks = true) ORDER BY mark_number))
    = (SELECT groupArray(tuple(*)) FROM (SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_no_ratio, with_marks = true) ORDER BY mark_number));

-- Writes only this column.
ALTER TABLE t_ratio UPDATE b = b + 1 WHERE 1;
ALTER TABLE t_no_ratio UPDATE b = b + 1 WHERE 1;

SELECT 'mutation of a column',
    (SELECT groupArray(tuple(*)) FROM (SELECT `b.mark` FROM mergeTreeIndex(currentDatabase(), t_ratio, with_marks = true) ORDER BY mark_number))
    = (SELECT groupArray(tuple(*)) FROM (SELECT `b.mark` FROM mergeTreeIndex(currentDatabase(), t_no_ratio, with_marks = true) ORDER BY mark_number));

-- Writes all columns.
ALTER TABLE t_ratio DELETE WHERE a % 10 = 0;
ALTER TABLE t_no_ratio DELETE WHERE a % 10 = 0;

SELECT 'mutation of all columns',
    (SELECT groupArray(tuple(*)) FROM (SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_ratio, with_marks = true) ORDER BY mark_number))
    = (SELECT groupArray(tuple(*)) FROM (SELECT * EXCEPT part_name FROM mergeTreeIndex(currentDatabase(), t_no_ratio, with_marks = true) ORDER BY mark_number));

-- The hashes of the uncompressed content cover the marks.
ALTER TABLE t_ratio ADD PROJECTION p (SELECT a, b, s ORDER BY b);
ALTER TABLE t_no_ratio ADD PROJECTION p (SELECT a, b, s ORDER BY b);
ALTER TABLE t_ratio MATERIALIZE PROJECTION p;
ALTER TABLE t_no_ratio MATERIALIZE PROJECTION p;

SELECT 'projection', count(), uniqExact(hash_of_uncompressed_files, uncompressed_hash_of_compressed_files) = 1
FROM system.projection_parts WHERE database = currentDatabase() AND name = 'p' AND active;

SELECT 'rows', count(), sum(a), sum(b), sum(length(s)) FROM t_ratio;
SELECT 'rows', count(), sum(a), sum(b), sum(length(s)) FROM t_no_ratio;
