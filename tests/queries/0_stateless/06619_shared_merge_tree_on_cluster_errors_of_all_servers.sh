#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: ON CLUSTER

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Several servers of the cluster return an error, and the client gets the first one. Another one says that the statement has changed the table. The
# client has to read that too, because whoever repeats `UPDATE v = v + 1` would add 2.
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

sql "CREATE TABLE t (k UInt64, v UInt64)
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', 'r') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO t VALUES (1, 0)"

# This server is the first host of the cluster $1 and does not have the table $2. The test reports for the other hosts what the next arguments say.
function update_on_cluster()
{
    local cluster=$1 table=$2 entry host number=2
    shift 2
    # The result has a row with the error of each server. Without it, only the exception is left.
    sql "ALTER TABLE $table ON CLUSTER $cluster UPDATE v = v + 1 WHERE 1 FORMAT Null" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out" &
    wait_for "SELECT uniqExact(entry) FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.$table %'" 1
    entry=$(sql "SELECT DISTINCT entry FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.$table %'")
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '$queue/$entry/finished'" 1
    for status in "$@"; do
        host=$(sql "SELECT extract(value, '127%2E0%2E0%2E$number:[0-9]+') FROM system.zookeeper WHERE path = '$queue' AND name = '$entry'")
        $CLICKHOUSE_KEEPER_CLIENT -q "create '$queue/$entry/finished/$host' '$status'" 2>&1
        number=$((number + 1))
    done
    wait
    # The server can see several errors at the same time, so it is not certain which one is the first.
    grep -oE "The statement has changed the table before|Of the 3 servers of the cluster, 1 have no error" "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out" | sort -u
    rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out"
}

changed='236\nThe statement has changed the table before'

echo "-- two replicas, both have an error"
update_on_cluster test_cluster_one_shard_two_replicas absent_in_replica "$changed"

echo "-- two shards, both have an error"
update_on_cluster test_cluster_two_shards absent_in_shard "$changed"

echo "-- three replicas, one has no error"
update_on_cluster test_cluster_one_shard_three_replicas_localhost absent_in_one_of_three '0\n' "$changed"

sql "SELECT k, v FROM t"
