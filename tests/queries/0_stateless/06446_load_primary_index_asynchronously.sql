-- Tags: no-fasttest
-- no-fasttest: needs an S3 disk.

-- The primary indexes of parts on object storage are loaded by a separate pool ahead of the index analysis. This must not
-- change the results, load an index twice, or load indexes that the query does not use.

DROP TABLE IF EXISTS t_index;
DROP TABLE IF EXISTS t_index_cache;

-- Settings that change when the index is loaded are fixed, because the test runner randomizes them.
CREATE TABLE t_index (k UInt64, v String) ENGINE = MergeTree ORDER BY k
SETTINGS storage_policy = 's3_no_cache', primary_key_lazy_load = 1, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
    index_granularity = 100, max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

CREATE TABLE t_index_cache AS t_index
SETTINGS storage_policy = 's3_no_cache', primary_key_lazy_load = 1, prewarm_primary_key_cache = 0, use_primary_key_cache = 1,
    index_granularity = 100, max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1;

-- 20 parts with overlapping ranges of keys.
SET async_insert = 0, max_block_size = 1000, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_insert_threads = 1;
INSERT INTO t_index SELECT intHash64(number), toString(number) FROM numbers(20000);
INSERT INTO t_index_cache SELECT intHash64(number), toString(number) FROM numbers(20000);
SELECT table, count() FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table ORDER BY table;

SET use_query_condition_cache = 0, enable_parallel_replicas = 0;

-- A new object of the table has no index in memory.
DETACH TABLE t_index;
ATTACH TABLE t_index;
SELECT sum(cityHash64(v)) FROM t_index SETTINGS load_primary_index_asynchronously = 1, log_comment = '06446: 1 no condition';
SELECT v FROM t_index WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 1, log_comment = '06446: 2 ahead';
SELECT v FROM t_index WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 1, log_comment = '06446: 3 again';

DETACH TABLE t_index;
ATTACH TABLE t_index;
SELECT v FROM t_index WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 0, log_comment = '06446: 4 by the analysis';

SELECT v FROM t_index_cache WHERE k = intHash64(12345) SETTINGS load_primary_index_asynchronously = 1, log_comment = '06446: 5 ahead, with the cache';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['LoadedPrimaryIndexFiles']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '06446: %'
ORDER BY log_comment;

SELECT 'the same number of requests', uniqExact(ProfileEvents['S3GetObject'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06446: 2 ahead', '06446: 4 by the analysis');

DROP TABLE t_index;
DROP TABLE t_index_cache;
