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

# A server cannot execute a statement with ON CLUSTER, because its table has no session with Keeper. If the statement has changed the table before
# that, the error has to say so: whoever repeats `UPDATE v = v + 1` would add 2. The worker of the queue stops before each attempt, and the nodes in
# Keeper of the other server come from the test.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

queue="/clickhouse/task_queue/ddl"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 1 --distributed_ddl_task_timeout 0 \
        --distributed_ddl_output_mode none -q "$1" 2>&1 < /dev/null
}

function wait_for()
{
    for _ in {1..1200}; do
        [[ $(sql "$1") == "$2" ]] && return
        sleep 0.1
    done
    echo "No answer $2 in time: $1"
}

function disable_failpoints()
{
    for name in ddl_worker_pause_before_attempt ddl_worker_forgets_on_cluster_query smt_join_throw_before_request; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function create()
{
    sql "CREATE TABLE $1 (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache'"
    sql "INSERT INTO $1 VALUES (1, 0)"
}

function lose_session()
{
    sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_request"
    sql "SYSTEM RECONNECT ZOOKEEPER"
    wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'" 1
}

# Until the worker stands before its first attempt.
function begin()
{
    sql "SYSTEM ENABLE FAILPOINT ddl_worker_pause_before_attempt"
    sql "ALTER TABLE $1 ON CLUSTER test_shard_localhost UPDATE v = v + 1 WHERE 1"
    sql "SYSTEM WAIT FAILPOINT ddl_worker_pause_before_attempt PAUSE"
    entry=$(sql "SELECT entry FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.$1 %' LIMIT 1")
    shard="$queue/$entry/shards/$(sql "SELECT name FROM system.zookeeper WHERE path = '$queue/$entry/shards'")"
}

function end()
{
    sql "SYSTEM DISABLE FAILPOINT ddl_worker_pause_before_attempt"
    wait_for "SELECT status FROM system.distributed_ddl_queue WHERE entry = '$entry'" Finished
    sql "SELECT if(exception_text = '', 'no error', concat(
            extract(exception_text, '(The statement has changed the table before|It is not known whether the statement has changed the table before)'),
            '|', extract(exception_text, 'maximum retries exceeded|readonly mode')))
        FROM system.distributed_ddl_queue WHERE entry = '$entry'"
    sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
    wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'" 0
    sql "SELECT v FROM $1"
}

echo "-- the statement is committed, then the server forgets it and the table loses its session"
create committed
sql "SYSTEM ENABLE FAILPOINT ddl_worker_forgets_on_cluster_query"
begin committed
sql "SYSTEM NOTIFY FAILPOINT ddl_worker_pause_before_attempt"
wait_for "SELECT v FROM committed" 1
sql "SYSTEM WAIT FAILPOINT ddl_worker_pause_before_attempt PAUSE"
lose_session committed
end committed

echo "-- another server executes the statement after an attempt of this one"
create other
lose_session other
begin other
sql "SYSTEM NOTIFY FAILPOINT ddl_worker_pause_before_attempt"
wait_for "SELECT value FROM system.zookeeper WHERE path = '$shard' AND name = 'tries_to_execute'" 1
$CLICKHOUSE_KEEPER_CLIENT -q "create '$shard/executed' 'other'" 2>&1
end other

echo "-- another server has tried it too, and nobody knows how far it came"
create unknown
lose_session unknown
begin unknown
$CLICKHOUSE_KEEPER_CLIENT -q "set '$shard/tries_to_execute' '1'" 2>&1
end unknown

echo "-- nobody else has tried it"
create alone
lose_session alone
begin alone
end alone
