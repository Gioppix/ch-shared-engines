#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function cleanup()
{
    for name in smt_insert_pause_before_commit smt_sweep_pause_after_list smt_orphans_have_no_lifetime; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap cleanup EXIT

# A sweep decides at any time between the upload of a part and its commit, or between the list of the objects and the look at Keeper.
# It must never delete an object that somebody needs, and must not take objects for orphans that a cleaner has deleted meanwhile.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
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

# Ends when a sweep has ended that began after the call.
function wait_for_sweep()
{
    local now
    now=$(sql "SELECT toUnixTimestamp(now())")
    for i in 1 2; do sql "SYSTEM START CLEANUP r$i"; done
    wait_for "SELECT toUInt64OrZero(extract(value, 'swept: ([0-9]+)')) > $now FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
}

function show()
{
    sql "SYSTEM SYNC REPLICA r1"
    sql "SYSTEM SYNC REPLICA r2"
    for i in 1 2; do sql "SELECT count(), sum(k) FROM r$i SETTINGS enable_filesystem_cache = 0"; done
    sql "SELECT extract(value, 'error: .*') FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
}

function start_insert()
{
    sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit"
    sql "INSERT INTO r1 SELECT number + 100 * $1 FROM numbers(100)" &
    sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE"
}

# Only tables without recovery can have such a short lifetime.
for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            shared_merge_tree_recovery_period_seconds = 0,
            shared_merge_tree_sweep_period = 1, shared_merge_tree_orphaned_objects_lifetime = 0,
            shared_merge_tree_max_orphaned_parts_in_sweep = 1"
done

# Where there are marks of the recovery, the age of an object counts from the newest one. Then the objects would be too young here.
sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"

echo "-- a whole sweep between the upload and the commit"
start_insert 0
wait_for_sweep
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
wait
wait_for_sweep
show

echo "-- the commit is between the list of the objects and the look at Keeper"
start_insert 1
sql "SYSTEM ENABLE FAILPOINT smt_sweep_pause_after_list"
for i in 1 2; do sql "SYSTEM START CLEANUP r$i"; done
sql "SYSTEM WAIT FAILPOINT smt_sweep_pause_after_list PAUSE"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
wait
sql "SYSTEM DISABLE FAILPOINT smt_sweep_pause_after_list"
wait_for_sweep
show

echo "-- merged parts are deleted between the list of their objects and the look at Keeper"
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-reader" --max_threads 1 --max_block_size 1 --function_sleep_max_microseconds_per_block 0 \
    -q "SELECT sum(k) FROM r1 WHERE sleepEachRow(3) = 0 FORMAT Null" > /dev/null 2>&1 &
wait_for "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-reader' AND read_rows > 0"
sql "OPTIMIZE TABLE r2 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM SYNC REPLICA r1"
wait_for_sweep
sql "SYSTEM ENABLE FAILPOINT smt_sweep_pause_after_list"
for i in 1 2; do sql "SYSTEM START CLEANUP r$i"; done
sql "SYSTEM WAIT FAILPOINT smt_sweep_pause_after_list PAUSE"
sql "SELECT countIf(value LIKE '%type: merge%') FROM system.zookeeper WHERE path = '$path/log'"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-reader' SYNC FORMAT Null"
wait
wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 FROM system.zookeeper WHERE path = '$path/log'"
sql "SYSTEM DISABLE FAILPOINT smt_sweep_pause_after_list"
wait_for_sweep
show
