#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: ON CLUSTER

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If a server dies after the commit of a lightweight UPDATE with ON CLUSTER and before it can report that, the queue executes the statement again.
# It must not add twice. Here the server forgets each statement once.

cluster="ON CLUSTER test_shard_localhost"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_lightweight_update 1 \
        --select_sequential_consistency 1 --distributed_ddl_output_mode none -q "$1" 2>&1 < /dev/null
}

function forget_and_run()
{
    sql "SYSTEM ENABLE FAILPOINT ddl_worker_forgets_on_cluster_query"
    sql "$1"
}

function disable_failpoints()
{
    for name in ddl_worker_forgets_on_cluster_query ddl_worker_does_not_ask_the_table; do sql "SYSTEM DISABLE FAILPOINT $name"; done
}
trap disable_failpoints EXIT

function show()
{
    sql "SELECT count(), sum(v) FROM $1"
}

# How many entries of the queue say that a table has executed them.
function count_marked()
{
    sql "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '/clickhouse/task_queue/ddl/' || entry || '/executed_tables'
        FROM system.distributed_ddl_queue WHERE query LIKE '%UPDATE $CLICKHOUSE_DATABASE.$1 %')"
}

for recovery in 0 10000; do
    t="t$recovery"
    echo "-- recovery period $recovery"
    sql "CREATE TABLE $t (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$t', '1')
        PARTITION BY k % 2 ORDER BY k SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1,
            shared_merge_tree_recovery_period_seconds = $recovery"
    sql "SYSTEM STOP MERGES $t"
    echo "-- nothing to update: the table is empty, or no row matches"
    forget_and_run "UPDATE $t $cluster SET v = v + 1 WHERE 1"
    sql "INSERT INTO $t VALUES (1, 1), (2, 2), (3, 3)"
    forget_and_run "UPDATE $t $cluster SET v = v + 1 WHERE k = 100"
    show $t
    count_marked $t
    echo "-- added once"
    forget_and_run "UPDATE $t $cluster SET v = v + 1 WHERE 1"
    show $t
    sql "SYSTEM ENABLE FAILPOINT ddl_worker_does_not_ask_the_table"
    forget_and_run "UPDATE $t $cluster SET v = v + 1 WHERE k != 2"
    sql "SYSTEM DISABLE FAILPOINT ddl_worker_does_not_ask_the_table"
    show $t
    count_marked $t
done
