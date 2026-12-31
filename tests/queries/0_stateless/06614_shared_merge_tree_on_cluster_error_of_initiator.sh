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

# The server that puts a statement with ON CLUSTER into the queue returns an error, but the statement is executed. The error has to say so, because
# whoever repeats `UPDATE v = v + 1` would add 2.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

queue="/clickhouse/task_queue/ddl"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --distributed_ddl_task_timeout 90 --distributed_ddl_output_mode throw -q "$1" 2>&1 < /dev/null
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
    sql "SYSTEM DISABLE FAILPOINT ddl_worker_loses_reply_of_enqueue"
    sql "SYSTEM DISABLE FAILPOINT ddl_on_cluster_status_loses_session"
}
trap disable_failpoints EXIT

sql "CREATE TABLE t (k UInt64, v UInt64)
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', 'r') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO t VALUES (1, 0)"

echo "-- the reply is lost when the statement is put into the queue"
sql "SYSTEM ENABLE FAILPOINT ddl_worker_loses_reply_of_enqueue"
sql "ALTER TABLE t ON CLUSTER test_shard_localhost UPDATE v = v + 1 WHERE 1" |
    grep -oE "It is not known whether the query is in the queue|KEEPER_EXCEPTION" | sort -u
wait_for "SELECT v FROM t" 1
sql "SELECT v FROM t"

echo "-- the session ends while the server waits for the others"
sql "SYSTEM ENABLE FAILPOINT ddl_on_cluster_status_loses_session"
sql "ALTER TABLE t ON CLUSTER test_shard_localhost UPDATE v = v + 1 WHERE 1" |
    grep -oE "the servers of the cluster execute it nevertheless|KEEPER_EXCEPTION" | sort -u
wait_for "SELECT v FROM t" 2
sql "SELECT v FROM t"

# This server is the first host of the cluster. The test reports for the second one.
echo "-- this server does not have the table, but another one has executed the statement"
sql "ALTER TABLE absent ON CLUSTER test_cluster_one_shard_two_replicas UPDATE v = v + 1 WHERE 1" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out" &
wait_for "SELECT uniqExact(entry) FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.absent %'" 1
entry=$(sql "SELECT DISTINCT entry FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.absent %'")
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$queue/$entry/finished'" 1
host=$(sql "SELECT extract(value, '127%2E0%2E0%2E2:[0-9]+') FROM system.zookeeper WHERE path = '$queue' AND name = '$entry'")
$CLICKHOUSE_KEEPER_CLIENT -q "create '$queue/$entry/finished/$host' '0\n'" 2>&1
wait
grep -oE "Of the 2 servers .* have not finished it yet|UNKNOWN_TABLE" "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out" | sort -u
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out"
