#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel-replicas, no-ordinary-database, no-replicated-database
# no-fasttest: needs S3
# no-parallel-replicas: compares what the query condition cache of this server skips
# no-ordinary-database: the UUID of a table needs an `Atomic` database
# no-replicated-database: `ON CLUSTER` is not allowed there

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two parts with the same name and different rows, one after the other. Caches must not take one for the other.
# The name comes back because the second table has the UUID of the first one. With `ON CLUSTER`, `CREATE` does not clear the caches.
# The first table is a `MergeTree` because it has to be dropped, and `SharedMergeTree` does not delete its objects yet.
# The second one is not dropped: it is compared with the object storage after the test.

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
columns="(k UInt64, v UInt64, w UInt64, PROJECTION p (SELECT v, w ORDER BY w))"
# The cache has an entry only if nothing else has excluded the granules before.
settings="index_granularity = 100, index_granularity_bytes = 10485760, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = ''"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --use_query_condition_cache 1 --max_threads 1 -q "$1" 2>&1
}

function show()
{
    sql "SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name"
    # From the projection. If the cache has no granule left, no projection is used either.
    sql "SELECT count() FROM t WHERE w > 500 AND v = 7 SETTINGS log_comment = '$1 projection'"
    # As a filter, and moved to `PREWHERE`: the cache is filled at different places.
    sql "SELECT count() FROM t WHERE v = 7 SETTINGS optimize_move_to_prewhere = 0, optimize_use_projections = 0, log_comment = '$1 filter'"
    sql "SELECT count() FROM t PREWHERE v = 7 SETTINGS optimize_use_projections = 0, log_comment = '$1 prewhere'"
    # The entries of this query also depend on the names of all its parts.
    sql "SELECT w FROM t WHERE v = 7 ORDER BY w LIMIT 2 SETTINGS use_top_k_dynamic_filtering = 1, optimize_use_projections = 0, log_comment = '$1 top'"
}

echo "-- no row matches, and the cache knows that"
sql "CREATE TABLE t UUID '$uuid' $columns ENGINE = MergeTree ORDER BY k SETTINGS $settings"
sql "SYSTEM STOP MERGES t"
# The block numbers of a `MergeTree` start at 1, those of a `SharedMergeTree` at 0.
sql "INSERT INTO t SELECT number, 1, number FROM numbers(1000)"
show 1
show 2

echo "-- all rows match, in a part with the same name"
sql "DROP TABLE t SYNC"
sql "CREATE TABLE t UUID '$uuid' ON CLUSTER test_shard_localhost $columns
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', 'r1') ORDER BY k SETTINGS storage_policy = 's3_cache', $settings"
sql "SYSTEM STOP MERGES t"
sql "INSERT INTO t SELECT 0, 1, 0"
sql "INSERT INTO t SELECT number, 7, number FROM numbers(1000)"
show 3
show 4

echo "-- queries on the first table that found something in the cache"
sql "SYSTEM FLUSH LOGS query_log"
sql "SELECT log_comment, ProfileEvents['QueryConditionCacheHits'] > 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '2 ') ORDER BY log_comment"
