-- Tags: no-fasttest
-- no-fasttest: needs an S3 disk.

-- The primary indexes of parts on object storage are loaded by a separate pool ahead of the index analysis. This must not
-- change the results, load an index twice, or load indexes that the query does not use.

DROP TABLE IF EXISTS t_index;
DROP TABLE IF EXISTS t_index_off;
DROP TABLE IF EXISTS t_index_cache;

-- Settings that change when the index is loaded are fixed, because the test runner randomizes them.
CREATE TABLE t_index (k UInt64, v String, p UInt8) ENGINE = MergeTree ORDER BY k PARTITION BY p
SETTINGS storage_policy = 's3_no_cache', primary_key_lazy_load = 1, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    index_granularity = 100, max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

-- The numbers of requests of a lookup are compared between these two tables, so nothing else reads them before: a read
-- leaves marks in the cache.
CREATE TABLE t_index_off AS t_index;

CREATE TABLE t_index_cache AS t_index
SETTINGS storage_policy = 's3_no_cache', primary_key_lazy_load = 1, prewarm_primary_key_cache = 0, use_primary_key_cache = 1,
    index_granularity = 100, max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

-- One part for each of the 20 partitions, with overlapping ranges of keys. A lookup by key has to look into all of them.
SET async_insert = 0, max_insert_threads = 1, max_block_size = 65536, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;
INSERT INTO t_index SELECT intHash64(number), toString(number), number % 20 FROM numbers(20000);
INSERT INTO t_index_off SELECT intHash64(number), toString(number), number % 20 FROM numbers(20000);
INSERT INTO t_index_cache SELECT intHash64(number), toString(number), number % 20 FROM numbers(20000);
SELECT table, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

-- The injection setting makes the read split the ranges of parts by the primary key even if it does not need to.
SET use_query_condition_cache = 0, enable_parallel_replicas = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

-- The insert leaves the index in memory. A new object of the table does not have it.
DETACH TABLE t_index;
ATTACH TABLE t_index;
DETACH TABLE t_index_off;
ATTACH TABLE t_index_off;

SELECT sum(cityHash64(v)) FROM t_index_cache SETTINGS load_primary_index_asynchronously = 1, log_comment = '06447: 1 no condition';
SELECT v FROM t_index WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 1, log_comment = '06447: 2 ahead';
SELECT v FROM t_index WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 1, log_comment = '06447: 3 again';

DETACH TABLE t_index_off;
ATTACH TABLE t_index_off;
SELECT v FROM t_index_off WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 0, log_comment = '06447: 4 by the analysis';

SELECT v FROM t_index_cache WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 1, log_comment = '06447: 5 ahead, with the cache';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['LoadedPrimaryIndexFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06447: %'
ORDER BY log_comment;

SELECT 'the same number of requests', uniqExact(ProfileEvents['S3GetObject'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06447: 2 ahead', '06447: 4 by the analysis');

DROP TABLE t_index;
DROP TABLE t_index_off;
DROP TABLE t_index_cache;
