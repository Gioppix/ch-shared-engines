#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER
# long: waits for pauses of several seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table that has found nothing to merge for a long time looks for a merge only every 10 minutes. It must not wait for so long if it has work,
# and the only reason was that it had no session in Keeper, that Keeper takes no requests for a while, or that merges have no memory or too few
# slots.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function finish()
{
    for name in smt_merges_long_idle smt_join_out_of_memory smt_merges_no_memory merge_mutate_task_pause_after_part_handoff; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    # A merge in the background would stop at the failpoint of a later test, and that one would wait for its own merge.
    for table in t other; do sql "SYSTEM STOP MERGES $table"; done
}
trap finish EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# The last look for a merge is over, and the next one comes after a pause.
function wait_for_look()
{
    wait_for "SELECT count() FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 't'
        AND log_name = 'BackgroundJobsAssignee:DataProcessing' AND delayed AND NOT scheduled AND NOT executing"
}

# The partition $1 with $2 parts, and the statement $3, if there is one. The table has not merged anything for a long time.
function prepare()
{
    sql "SYSTEM STOP MERGES t"
    sql "SYSTEM ENABLE FAILPOINT smt_merges_long_idle"
    for ((k = 1; k <= $2; ++k)); do sql "INSERT INTO t SELECT $1, $k"; done
    [[ -z "${3:-}" ]] || sql "$3"
    wait_for_look
    sql "SYSTEM DISABLE FAILPOINT smt_merges_long_idle"
}

# Two merges of another table, which do not end. Their partitions begin with $1.
function take_two_slots()
{
    sql "SYSTEM STOP MERGES other"
    for k in {1..10}; do sql "INSERT INTO other SELECT $1 + number, $k FROM numbers(2)"; done
    sql "SYSTEM ENABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
    sql "SYSTEM START MERGES other"
    wait_for "SELECT count() = 2 FROM system.merges WHERE database = currentDatabase() AND table = 'other'"
}

function show()
{
    sql "SELECT count(), sum(k) FROM t WHERE p = $1"
}

# $2 is the number of parts from before the merge.
function wait_for_merge()
{
    wait_for "SELECT count() < $2 FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active AND partition = '$1'"
    show "$1"
}

for table in t other; do
    sql "CREATE TABLE $table (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/$table', '1') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache'"
done

echo "-- the table had no session at its last look"
prepare 1 10
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "SYSTEM START MERGES t"
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
wait_for_merge 1 10

echo "-- Keeper has refused a request of another table for lack of memory"
prepare 2 10
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "DETACH TABLE other"
sql "ATTACH TABLE other"
sql "SYSTEM START MERGES t"
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
wait_for_merge 2 10

echo "-- the merges of the server are at their memory limit"
prepare 3 10
sql "SYSTEM ENABLE FAILPOINT smt_merges_no_memory"
sql "SYSTEM START MERGES t"
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_merges_no_memory"
wait_for_merge 3 10

# From now on, two busy slots are enough to hold back mutations and large merges. Not from the settings of the server, because one with little
# memory makes the pool smaller than they say.
slots=$(sql "SELECT value FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize'")

echo "-- a mutation has to wait until more slots are free"
sql "ALTER TABLE t MODIFY SETTING number_of_free_entries_in_pool_to_execute_mutation = $slots"
prepare 4 1 "ALTER TABLE t DELETE IN PARTITION 4 WHERE k = 2 SETTINGS mutations_sync = 0"
take_two_slots 1
sql "SYSTEM START MERGES t"
wait_for_look
sql "SELECT 'done', is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't'"
sql "SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 't'"
show 4

echo "-- a merge is too large until more slots are free"
prepare 5 6
bytes=$(sql "SELECT sum(bytes_on_disk) + 1 FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active AND partition = '5'")
sql "ALTER TABLE t MODIFY SETTING number_of_free_entries_in_pool_to_lower_max_size_of_merge = $slots, max_bytes_to_merge_at_min_space_in_pool = 1,
    max_bytes_to_merge_at_max_space_in_pool = $bytes"
take_two_slots 3
sql "SYSTEM START MERGES t"
wait_for_look
sql "SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active AND partition = '5'"
sql "SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
wait_for_merge 5 6
