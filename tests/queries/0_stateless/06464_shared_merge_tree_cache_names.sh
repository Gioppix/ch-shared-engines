#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel-replicas
# no-fasttest: needs S3
# no-parallel-replicas: compares what the query condition cache of this server skips

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two parts with the same name and different rows, one after the other. Caches must not take one for the other.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --use_query_condition_cache 1 --max_threads 1 -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE t UUID '$uuid' (k UInt64, v UInt64, w UInt64, PROJECTION p (SELECT v, w ORDER BY w))
        ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', 'r1') ORDER BY k SETTINGS storage_policy = 's3_cache', index_granularity = 100"
}

function show()
{
    sql "SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"
    # As a filter, and moved to `PREWHERE`: the cache is filled at different places.
    sql "SELECT count() FROM t WHERE v = 7 SETTINGS optimize_move_to_prewhere = 0, optimize_use_projections = 0, log_comment = '$1 filter'"
    sql "SELECT count() FROM t PREWHERE v = 7 SETTINGS optimize_use_projections = 0, log_comment = '$1 prewhere'"
    # From the projection.
    sql "SELECT count() FROM t WHERE w > 500 AND v = 7 SETTINGS force_optimize_projection_name = 'p', log_comment = '$1 projection'"
}

echo "-- no row matches, and the cache knows that"
create
sql "INSERT INTO t SELECT number, 1, number FROM numbers(1000)"
show 1
show 2

echo "-- all rows match, in a part with the same name"
sql "DROP TABLE t SYNC"
create
sql "INSERT INTO t SELECT number, 7, number FROM numbers(1000)"
show 3
show 4

echo "-- queries that found something in the cache"
sql "SYSTEM FLUSH LOGS query_log"
sql "SELECT log_comment, ProfileEvents['QueryConditionCacheHits'] > 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment != '' ORDER BY log_comment"
