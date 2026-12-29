#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: the pause between two attempts grows from 5 seconds on

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_join_throw_before_request;
        SYSTEM DISABLE FAILPOINT smt_load_parts_fail;
        SYSTEM DISABLE FAILPOINT smt_load_parts_out_of_memory;
    "
}
trap disable_failpoints EXIT

# An error that is not known to go away by itself, like a 403 of the object storage, stops an attempt to join. The table must not stay
# readonly for ever because of that.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..900}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
    exit 1
}

function wait_for_failures()
{
    wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%Injected failure%failed in a row: $1, the next one is at 20%' FROM system.replicas
        WHERE database = currentDatabase() AND table = 't'"
}

function wait_for_join()
{
    wait_for "SELECT NOT is_readonly AND zookeeper_exception = '' FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
}

function count_closed_epochs()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/closed_epochs'"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'"
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO t VALUES (1)"

echo "-- one failure"
sql "DETACH TABLE t"
sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_request"
sql "ATTACH TABLE t"
wait_for_failures 1
sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
sql "INSERT INTO t VALUES (0)" | grep -o -m1 TABLE_IS_READ_ONLY
wait_for_join
sql "INSERT INTO t VALUES (2)"
sql "SELECT k FROM t ORDER BY k"

echo "-- before the epoch is created, an attempt leaves nothing in Keeper"
sql "DETACH TABLE t"
closed=$(count_closed_epochs)
sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_request"
for _ in {1..20}; do
    sql "ATTACH TABLE t"
    wait_for_failures 1
    sql "DETACH TABLE t"
done
echo $(($(count_closed_epochs) - closed))

echo "-- three failures"
sql "ATTACH TABLE t"
wait_for_failures 3
sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
wait_for_join
echo $(($(count_closed_epochs) - closed))
sql "SELECT k FROM t ORDER BY k"

# Each attempt closes the epoch of the one before, and its watch wakes up the task too. Without the pause, that would never end.
echo "-- after the epoch was created, a sign of life does not begin the next attempt"
sql "DETACH TABLE t"
closed=$(count_closed_epochs)
sql "SYSTEM ENABLE FAILPOINT smt_load_parts_fail"
sql "ATTACH TABLE t"
wait_for_failures 3
epoch=$(get_epoch)
sign="SELECT version FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'alive'"
last_sign=$(sql "$sign")
# Without the node, the epoch was closed.
wait_for "SELECT ifNull(($sign) > $last_sign, 1)"
[[ $(get_epoch) == "$epoch" ]] || echo "it has joined again"
sql "SYSTEM DISABLE FAILPOINT smt_load_parts_fail"
wait_for_join
echo $(($(count_closed_epochs) - closed))
sql "INSERT INTO t VALUES (3)"
sql "SELECT k FROM t ORDER BY k"

echo "-- the same with an error that goes away by itself: the first pause has 0.1 s, each one twice as much, and a statement waits"
sql "DETACH TABLE t"
closed=$(count_closed_epochs)
sql "SYSTEM ENABLE FAILPOINT smt_load_parts_out_of_memory"
sql "ATTACH TABLE t"
wait_for "SELECT count() >= $closed + 6 FROM system.zookeeper WHERE path = '$path/closed_epochs'"
sql "SYSTEM DISABLE FAILPOINT smt_load_parts_out_of_memory"
sql "INSERT INTO t VALUES (4)"
# 0.2 + 0.4 + 0.8 + 1.6 + 3.2 seconds. A slow server only makes it longer.
sql "SELECT max(ctime) - min(ctime) >= 5 FROM (SELECT ctime FROM system.zookeeper WHERE path = '$path/closed_epochs' ORDER BY czxid LIMIT 6 OFFSET $closed)"
sql "SELECT k FROM t ORDER BY k"

echo "-- one error of the other kind after several short pauses does not make the pause much longer"
sql "DETACH TABLE t"
closed=$(count_closed_epochs)
sql "SYSTEM ENABLE FAILPOINT smt_load_parts_out_of_memory"
sql "ATTACH TABLE t"
wait_for "SELECT count() >= $closed + 5 FROM system.zookeeper WHERE path = '$path/closed_epochs'"
sql "SYSTEM ENABLE FAILPOINT smt_load_parts_fail"
sql "SYSTEM DISABLE FAILPOINT smt_load_parts_out_of_memory"
wait_for "SELECT zookeeper_exception LIKE '%Injected failure%' FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "SYSTEM DISABLE FAILPOINT smt_load_parts_fail"
# It is twice the last pause, not one of some minutes.
sql "SELECT parseDateTimeBestEffort(extract(zookeeper_exception, 'the next one is at ([0-9: -]+)'), serverTimezone()) < now() + 60
    FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
wait_for_join
sql "SELECT count() FROM t"
