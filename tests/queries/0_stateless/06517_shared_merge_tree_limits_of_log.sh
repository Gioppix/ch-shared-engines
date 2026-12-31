#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: a replica waits between two joins

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash;
        SYSTEM DISABLE FAILPOINT smt_load_parts_fail;
        SYSTEM DISABLE FAILPOINT smt_updater_pause;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
    "
}
trap disable_failpoints EXIT

# The log of a table has a limit: a slow replica lets go of it, and if that does not help, inserts wait and are refused in the end.

root="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..900}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    local table=$1 replica=$2 max_entries=$3 settings=$4
    sql "CREATE TABLE ${table}_$replica (k UInt64) ENGINE = SharedMergeTree('$root/$table', '$replica') PARTITION BY k ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = 0,
            cleanup_delay_period_random_add = 0, shared_merge_tree_max_log_entries = $max_entries, $settings"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$root/$1/members' AND name = '$2'"
}

function is_closed()
{
    echo "SELECT count() FROM system.zookeeper WHERE path = '$root/$1/closed_epochs' AND name = '$2'"
}

# Inserts one row after the other until an insert is refused. The others were inserted, and the refused one was not.
function insert_until_refused()
{
    local table=$1 output i
    for i in {1..20}; do
        output=$(sql "INSERT INTO $table VALUES ($i)")
        [[ -n "$output" ]] && break
    done
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1
    grep -oE "Keeper works, but .*" <<< "$output" | head -n 1 | sed -E 's/(\.|: While executing) .*//; s/[0-9]+ entries/N entries/; s/entry [0-9]+ of [0-9]+/entry N of N/'
    # If it was the replica itself that did not advance: it is so far behind that it joins again.
    sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
    wait_for "SELECT count() = $i - 1 FROM $table"
    sql "SELECT count() = $i - 1, count() BETWEEN 3 AND 7 FROM $table"
}

function insert_until_accepted()
{
    for _ in {1..300}; do
        [[ -z $(sql "INSERT INTO $1 VALUES (100)") ]] && break
        sleep 0.1
    done
    sql "SELECT count() FROM $1 WHERE k = 100"
}

echo "-- the second replica is slow: it closes its epoch and joins again"
create slow 1 100000 "cleanup_delay_period = 1"
create slow 2 5 "cleanup_delay_period = 1"
first=$(get_epoch slow 1)
second=$(get_epoch slow 2)
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "INSERT INTO slow_1 SELECT number FROM numbers(20)"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
wait_for "$(is_closed slow "$second")"
wait_for "SELECT count() == 20 FROM slow_2"
[[ $(get_epoch slow 1) == "$first" ]] || echo "the first replica has another epoch"
[[ $(get_epoch slow 2) != "$second" ]] || echo "the second replica has the same epoch"
sql "SELECT count() FROM slow_1"

echo "-- it cannot read the parts when it joins: it does not hold back the log, and waits before it tries again"
sql "SYSTEM ENABLE FAILPOINT smt_load_parts_fail"
sql "DETACH TABLE slow_2"
sql "ATTACH TABLE slow_2"
sql "INSERT INTO slow_1 SELECT 20 + number FROM numbers(20)"
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%too far behind the log%' FROM system.replicas WHERE database = currentDatabase() AND table = 'slow_2'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/slow/epochs'"
wait_for "SELECT count() <= 5 FROM system.zookeeper WHERE path = '$root/slow/log'"
sql "SYSTEM DISABLE FAILPOINT smt_load_parts_fail"
wait_for "SELECT count() == 40 FROM slow_2"

echo "-- SYSTEM RESTORE REPLICA does not wait for that"
sql "SYSTEM ENABLE FAILPOINT smt_load_parts_fail"
sql "DETACH TABLE slow_2"
sql "ATTACH TABLE slow_2"
sql "INSERT INTO slow_1 SELECT 40 + number FROM numbers(20)"
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%too far behind the log%' FROM system.replicas WHERE database = currentDatabase() AND table = 'slow_2'"
# The name is still there, so this is refused.
sql "SYSTEM RESTORE REPLICA slow_2" | grep -oE "so there is nothing to restore|\((BAD_ARGUMENTS|TABLE_IS_READ_ONLY)\)" | sort -u
# On a slow machine, the replica has tried to join once more by now. If the log was short at that time, it keeps its epoch and gives signs of life,
# so the statement is refused. Only a long log lets it close the epoch.
for i in {1..5}; do
    output=$(sql "SYSTEM DROP REPLICA '2' FROM TABLE slow_1")
    [[ "$output" == *"(TABLE_WAS_NOT_DROPPED)"* ]] || break
    second=$(get_epoch slow 2)
    sql "INSERT INTO slow_1 SELECT 40 + 20 * $i + number FROM numbers(20)"
    wait_for "$(is_closed slow "$second")"
done
[[ -z "$output" ]] || echo "$output"
sql "SYSTEM DISABLE FAILPOINT smt_load_parts_fail"
sql "SYSTEM RESTORE REPLICA slow_2"
sql "SELECT count() FROM slow_2 WHERE k < 60 SETTINGS select_sequential_consistency = 1"

echo "-- a replica is gone: inserts are refused until it is back"
create gone 1 3 "cleanup_delay_period = 1"
create gone 2 3 "cleanup_delay_period = 1"
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE gone_2"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
insert_until_refused gone_1
sql "ATTACH TABLE gone_2"
insert_until_accepted gone_1

echo "-- the replica that inserts does not advance: the log was short when it has read it"
create stuck 1 3 "cleanup_delay_period = 1"
sql "SYSTEM SYNC REPLICA stuck_1"
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
insert_until_refused stuck_1
insert_until_accepted stuck_1

echo "-- the same if the replies of its commits are lost, and for a replica that has not inserted for some time"
for replica in 1 2; do
    create lost $replica 3 "cleanup_delay_period = 1"
done
for replica in 1 2; do
    sql "SYSTEM SYNC REPLICA lost_$replica"
done
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
for i in {1..20}; do
    sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
    output=$(sql "INSERT INTO lost_1 SETTINGS async_insert = 0, insert_keeper_max_retries = 0, insert_keeper_fault_injection_probability = 0 VALUES ($i)")
    [[ "$output" == *"(UNKNOWN_STATUS_OF_INSERT)"* ]] || break
done
grep -oE "nothing was inserted. Keeper works, but the log of the table" <<< "$output" | head -n 1
sql "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "INSERT INTO lost_2 VALUES (100)" | grep -oE "nothing was inserted. Keeper works, but the log of the table" | head -n 1
sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
for replica in 1 2; do
    wait_for "SELECT count() = $i - 1 AND count() BETWEEN 3 AND 7 FROM lost_$replica"
done
insert_until_accepted lost_2

echo "-- nobody is behind, but nothing is cleaned"
# With recovery, the object storage would be the first reason, see below.
create kept 1 3 "cleanup_delay_period = 100000, max_cleanup_delay_period = 100001, shared_merge_tree_recovery_period_seconds = 0"
insert_until_refused kept_1

echo "-- the state in the object storage is behind"
create recoverable 1 3 "cleanup_delay_period = 1, shared_merge_tree_recovery_period_seconds = 30"
insert_until_refused recoverable_1
