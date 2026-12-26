-- Tags: no-fasttest
-- no-fasttest: needs an S3 disk.

-- Opening a data part in packed storage on object storage must take one request for the beginning of the archive, not one
-- for the list of its files and one for each small file. With a filesystem cache it must not download 4 MiB either.

DROP TABLE IF EXISTS t_head;
DROP TABLE IF EXISTS t_separate;
DROP TABLE IF EXISTS t_long_index;
DROP TABLE IF EXISTS t_cached;
DROP TABLE IF EXISTS t_cached_small;
DROP TABLE IF EXISTS t_encrypted;
DROP TABLE IF EXISTS t_encrypted_cached;

-- Settings that change the files of a part or when they are read are fixed, because the test runner randomizes them.
CREATE TABLE t_head (k UInt64, d Date, s String, PROJECTION p (SELECT s, count() GROUP BY s))
ENGINE = MergeTree ORDER BY k PARTITION BY toYYYYMM(d)
SETTINGS storage_policy = 's3_no_cache', min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = '1T',
    primary_key_lazy_load = 1, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1,
    packed_part_head_size = 65536;

CREATE TABLE t_separate AS t_head SETTINGS storage_policy = 's3_no_cache', min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = '1T',
    primary_key_lazy_load = 1, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1,
    packed_part_head_size = 0;

-- The index of the archive alone is longer than the head.
CREATE TABLE t_long_index AS t_head SETTINGS storage_policy = 's3_no_cache', min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = 0,
    primary_key_lazy_load = 1, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1,
    packed_part_head_size = 100;

SET async_insert = 0, max_insert_threads = 1, optimize_trivial_insert_select = 0;

INSERT INTO t_head SELECT number, '2026-01-01', number % 10 FROM numbers(1000);
INSERT INTO t_head SELECT number, '2026-01-01', number % 10 FROM numbers(1000, 1000);
INSERT INTO t_head SELECT number, '2026-01-01', number % 10 FROM numbers(2000, 1000);
INSERT INTO t_separate SELECT * FROM t_head ORDER BY k;
INSERT INTO t_long_index SELECT * FROM t_head ORDER BY k;

DETACH TABLE t_head;
DETACH TABLE t_separate;
DETACH TABLE t_long_index;
ATTACH TABLE t_head SETTINGS log_comment = 'packed_part_head: head';
ATTACH TABLE t_separate SETTINGS log_comment = 'packed_part_head: separate';
ATTACH TABLE t_long_index SETTINGS log_comment = 'packed_part_head: long index';

SELECT count(), sum(k), uniqExact(s) FROM t_head;
SELECT count(), sum(k), uniqExact(s) FROM t_separate;
SELECT count(), sum(k), uniqExact(s) FROM t_long_index;
SELECT s, count() FROM t_head GROUP BY s ORDER BY s LIMIT 2 SETTINGS force_optimize_projection = 1, optimize_use_projections = 1;

-- The test runner randomizes whether the cache is used.
SET enable_filesystem_cache = 1, read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 0;

-- About 8 MiB of data that cannot be compressed.
CREATE TABLE t_cached (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = '1T',
    primary_key_lazy_load = 1, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    packed_part_head_size = 65536;
INSERT INTO t_cached SELECT number, randomString(1024) FROM numbers(8192) SETTINGS enable_filesystem_cache_on_write_operations = 0;
DETACH TABLE t_cached;
ATTACH TABLE t_cached SETTINGS log_comment = 'packed_part_head: cached';

-- The cache downloads the rest of a segment in the background, which the counters of the query do not have. So check how far its
-- segments go. An encrypted file begins with a header of 64 bytes.
SELECT 'only the head is in the cache', count() > 0, max(file_segment_range_end) < 65536 + 64
FROM system.filesystem_cache
WHERE cache_path IN (
    SELECT arrayJoin(cache_paths) FROM system.remote_data_paths
    WHERE endsWith(local_path, '/data.packed')
        AND position(local_path, (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 't_cached')) > 0);
SELECT count(), sum(length(s)) FROM t_cached;

-- About 500 KiB. Such a part is read as a whole if there is a filesystem cache, so the query finds it there. Other tests cannot
-- evict it, because the cache belongs to this test.
CREATE TABLE t_cached_small (k UInt64, s String) ENGINE = MergeTree ORDER BY k
SETTINGS disk = disk(type = cache, name = '06446_packed_part_head', disk = 's3_disk', path = '06446_packed_part_head/', max_size = '256Mi'),
    min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = '1T',
    primary_key_lazy_load = 1, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    packed_part_head_size = 65536;
INSERT INTO t_cached_small SELECT number, randomString(1024) FROM numbers(500) SETTINGS enable_filesystem_cache_on_write_operations = 0;
DETACH TABLE t_cached_small;
ATTACH TABLE t_cached_small SETTINGS log_comment = 'packed_part_head: cached small';
SELECT count(), sum(length(s)) FROM t_cached_small SETTINGS log_comment = 'packed_part_head: cached small, query';

-- An encrypted disk reads the header of the file first. That must not widen the read of the head.
CREATE TABLE t_encrypted AS t_cached SETTINGS storage_policy = 's3_no_cache_encrypted', min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = '1T',
    primary_key_lazy_load = 1, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    packed_part_head_size = 65536;
CREATE TABLE t_encrypted_cached AS t_cached SETTINGS storage_policy = 's3_cache_encrypted', min_bytes_for_full_part_storage = '1T', min_bytes_for_wide_part = '1T',
    primary_key_lazy_load = 1, prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    packed_part_head_size = 65536;
INSERT INTO t_encrypted SELECT number, randomString(1024) FROM numbers(8192);
INSERT INTO t_encrypted_cached SELECT number, randomString(1024) FROM numbers(8192) SETTINGS enable_filesystem_cache_on_write_operations = 0;
DETACH TABLE t_encrypted;
DETACH TABLE t_encrypted_cached;
ATTACH TABLE t_encrypted SETTINGS log_comment = 'packed_part_head: encrypted';
ATTACH TABLE t_encrypted_cached SETTINGS log_comment = 'packed_part_head: encrypted, cached';

SELECT 'only the head is in the cache, encrypted', count() > 0, max(file_segment_range_end) < 65536 + 64
FROM system.filesystem_cache
WHERE cache_path IN (
    SELECT arrayJoin(cache_paths) FROM system.remote_data_paths
    WHERE endsWith(local_path, '/data.packed')
        AND position(local_path, (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 't_encrypted_cached')) > 0);
SELECT count(), sum(length(s)) FROM t_encrypted;
SELECT count(), sum(length(s)) FROM t_encrypted_cached;

SYSTEM FLUSH LOGS query_log;

-- Three parts with a projection each, and the version of the format of the table.
SELECT 'one request for each archive', ProfileEvents['S3GetObject'] <= 3 * 2 + 1
FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'packed_part_head: head';

SELECT 'many requests without the head', ProfileEvents['S3GetObject'] >= 10
FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'packed_part_head: separate';

SELECT 'a cached disk downloads only the head', ProfileEvents['S3GetObject'] <= 2, ProfileEvents['ReadBufferFromS3Bytes'] <= 65536 + 1
FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'packed_part_head: cached';

SELECT 'a cached disk downloads a small part as a whole', ProfileEvents['S3GetObject'] <= 2, ProfileEvents['ReadBufferFromS3Bytes'] > 500 * 1024
FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'packed_part_head: cached small';

SELECT 'requests of the first query', ProfileEvents['S3GetObject']
FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'packed_part_head: cached small, query';

-- One request for the head and one for `format_version.txt`. With a cache the header of each encrypted file is a request of its own.
SELECT log_comment, ProfileEvents['S3GetObject'] <= if(log_comment LIKE '%cached', 3, 2), ProfileEvents['ReadBufferFromS3Bytes'] <= 65536 + 1000
FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'packed_part_head: encrypted%' ORDER BY log_comment;

DROP TABLE t_head;
DROP TABLE t_separate;
DROP TABLE t_long_index;
DROP TABLE t_cached;
DROP TABLE t_cached_small;
DROP TABLE t_encrypted;
DROP TABLE t_encrypted_cached;
