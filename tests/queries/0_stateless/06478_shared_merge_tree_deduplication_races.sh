#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
        SYSTEM DISABLE FAILPOINT smt_updater_pause;
    "
}
trap disable_failpoints EXIT

# The same rows are inserted twice, and the second insert cannot know this before its upload, or the client does not know the
# outcome of the first one.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 "${@:2}" -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

for replica in 1 2; do
    sql "CREATE TABLE r$replica (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$replica') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

echo "-- both are uploaded before one of them is committed"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit"
sql "INSERT INTO r1 VALUES (1, 1)" &
sql "INSERT INTO r2 VALUES (1, 1)" &
wait_for "SELECT count() = 2 FROM system.processes
    WHERE current_database = currentDatabase() AND query_kind = 'Insert' AND ProfileEvents['S3PutObject'] > 0"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
wait
sql "SELECT * FROM r1 ORDER BY ALL SETTINGS select_sequential_consistency = 1"

echo "-- an async insert has its block number already. Only its rows that are not in the table yet are uploaded again"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_send"
for k in 1 2 3; do
    sql "INSERT INTO r1 VALUES (2, $k)" --async_insert 1 --wait_for_async_insert 0 --async_insert_use_adaptive_busy_timeout 0 \
        --async_insert_busy_timeout_max_ms 600000
done
sql "SYSTEM FLUSH ASYNC INSERT QUEUE r1" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_send PAUSE"
sql "INSERT INTO r2 VALUES (2, 2)"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send"
wait
sql "SELECT p, k, _partition_id, _partition_value.1 FROM r1 WHERE p = 2 ORDER BY k"

echo "-- this replica is late. The insert is a duplicate, but it ends only when the next query on this replica sees the rows"
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "INSERT INTO r1 VALUES (3, 1)"
sql "INSERT INTO r2 VALUES (3, 1)" &
wait_for "SELECT count() = 1 FROM system.processes
    WHERE current_database = currentDatabase() AND query_kind = 'Insert' AND ProfileEvents['ZooKeeperSync'] > 0"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
wait
sql "SELECT k FROM r2 WHERE p = 3"

function insert_with_unknown_outcome()
{
    sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
    sql "SYSTEM ENABLE FAILPOINT $1"
    sql "$2" | grep -oE "UNKNOWN_STATUS_OF_INSERT|The insert can be repeated without changes" | sort -u
    sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
}

echo "-- the client does not know the outcome and repeats the insert. The first one was committed"
insert_with_unknown_outcome smt_commit_write_zk_fail_after_op "INSERT INTO r1 VALUES (4, 1)"
sql "INSERT INTO r2 VALUES (4, 1)"
sql "SELECT k FROM r2 WHERE p = 4"

echo "-- the first one was not committed"
insert_with_unknown_outcome smt_commit_write_zk_fail_before_op "INSERT INTO r1 VALUES (5, 1)"
sql "INSERT INTO r2 VALUES (5, 1)"
sql "SELECT k FROM r2 WHERE p = 5"
# So that the audit does not find the object of the first one before the background task has deleted it.
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/block_numbers/5'"
