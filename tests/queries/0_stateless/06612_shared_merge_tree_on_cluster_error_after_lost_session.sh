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

# A server cannot execute a statement with ON CLUSTER, because its table has no session with Keeper. If another server has executed it, the error has
# to say so: whoever repeats `UPDATE v = v + 1` would add 2. The other server is a second replica here. It changes the table without the queue, and the
# test creates the nodes that it would leave there. The worker of the queue stops before each attempt. An error that is known to come from before any
# change stays as it is.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

queue="/clickhouse/task_queue/ddl"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 1 --select_sequential_consistency 1 \
        --distributed_ddl_task_timeout 0 --distributed_ddl_output_mode none -q "$1" 2>&1 < /dev/null
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1" 2>&1
}

function wait_for()
{
    local deadline=$((SECONDS + 90))
    while ((SECONDS < deadline)); do
        [[ $(sql "$1") == "$2" ]] && return
        sleep 0.1
    done
    echo "No answer $2 in time: $1"
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT ddl_worker_pause_before_attempt"
    sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
}
trap disable_failpoints EXIT

# Until the worker stands before its first attempt. $2: what the statement adds to `v`. $3: whether the table has a session.
function begin()
{
    for replica in "" _on_other_server; do
        sql "CREATE TABLE $1$replica (k UInt64, v UInt64)
            ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', 'r$replica') ORDER BY k SETTINGS storage_policy = 's3_cache'"
    done
    sql "INSERT INTO $1 VALUES (1, 0)"
    if [ -z "${3:-}" ]; then
        sql "DETACH TABLE $1 SYNC"
        sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_request"
        sql "ATTACH TABLE $1"
        wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%Injected failure%' FROM system.replicas WHERE database = currentDatabase() AND table = '$1'" 1
    fi

    sql "SYSTEM ENABLE FAILPOINT ddl_worker_pause_before_attempt"
    sql "ALTER TABLE $1 ON CLUSTER test_shard_localhost UPDATE v = v + ${2:-1} WHERE 1"
    sql "SYSTEM WAIT FAILPOINT ddl_worker_pause_before_attempt PAUSE"
    entry=$(sql "SELECT entry FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.$1 %' LIMIT 1")
    shard="$queue/$entry/shards/$(sql "SELECT name FROM system.zookeeper WHERE path = '$queue/$entry/shards'")"
}

function update_on_other_server()
{
    sql "ALTER TABLE $1_on_other_server UPDATE v = v + 1 WHERE 1"
}

function end()
{
    sql "SYSTEM DISABLE FAILPOINT ddl_worker_pause_before_attempt"
    wait_for "SELECT status FROM system.distributed_ddl_queue WHERE entry = '$entry'" Finished
    sql "SELECT if(exception_text = '', 'no error', concat(
            extract(exception_text, 'The statement has changed the table before|It is not known whether the statement has changed the table before'),
            '|', extract(exception_text, 'maximum retries exceeded|readonly mode|UNKNOWN_IDENTIFIER')))
        FROM system.distributed_ddl_queue WHERE entry = '$entry'"
    sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
    sql "DETACH TABLE $1 SYNC"
    sql "ATTACH TABLE $1"
    wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'" 0
    sql "SELECT v FROM $1"
}

echo "-- another server has committed the statement, and stopped before it could report that"
begin committed
update_on_other_server committed
keeper "create '$queue/$entry/executed_tables' 'other'"
keeper "create '$queue/$entry/executed_tables/incarnation' 'other'"
end committed

echo "-- another server executes the statement after an attempt of this one"
begin executed
sql "SYSTEM NOTIFY FAILPOINT ddl_worker_pause_before_attempt"
wait_for "SELECT value FROM system.zookeeper WHERE path = '$shard' AND name = 'tries_to_execute'" 1
update_on_other_server executed
keeper "create '$shard/executed' 'other'"
end executed

echo "-- another server has tried it too, and nobody knows how far it came"
begin unknown
keeper "set '$shard/tries_to_execute' '1'"
end unknown

echo "-- nobody else has tried it"
begin alone
end alone

# Another replica holds the lock of the shard until it gives up. It has made all attempts, and this one only waits.
function hold_lock_and_give_up()
{
    keeper "create '$shard/lock' 'other'"
    keeper "set '$shard/tries_to_execute' '5'"
    keeper "create '$shard/max_tries_exceeded' '$1'"
}

echo "-- another server has made all attempts, and says that they failed before a change"
begin waits
hold_lock_and_give_up 'other\n5'
end waits

echo "-- another server has given up after attempts of a third one"
begin waits_unknown
hold_lock_and_give_up 'other\n2'
end waits_unknown

echo "-- another shard has changed another table, and this one has an error before a change"
begin two_shards missing with_session
keeper "create '$queue/$entry/shards/other' 'other'"
keeper "create '$queue/$entry/executed_tables' 'other'"
keeper "create '$queue/$entry/executed_tables/incarnation' 'other'"
end two_shards
