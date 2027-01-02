#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: waits for pauses of 30 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table that has found nothing to merge for a long time looks for a merge only every 10 minutes. It must not wait for so long if it had work
# and could not begin it. Nothing wakes it when the reason is gone.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function finish()
{
    for name in smt_merges_long_idle smt_assign_job_conflict smt_merge_selecting_task_reach_memory_limit smt_open_part_fail \
        merge_mutate_task_pause_after_part_handoff; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    # A merge in the background would stop at the failpoint of a later test, and that one would wait for its own merge.
    for table in r1 r2; do sql "SYSTEM STOP MERGES $table"; done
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

# The last look of r1 for a merge is over, and the next one comes after a pause.
function wait_for_look()
{
    wait_for "SELECT count() FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 'r1'
        AND log_name = 'BackgroundJobsAssignee:DataProcessing' AND delayed AND NOT scheduled AND NOT executing"
}

# The partition $1 with 10 parts on both replicas. The table r1 has not merged anything for a long time.
function prepare()
{
    for table in r1 r2; do sql "SYSTEM STOP MERGES $table"; done
    sql "SYSTEM ENABLE FAILPOINT smt_merges_long_idle"
    for k in {1..10}; do sql "INSERT INTO r1 SELECT $1, $k"; done
    wait_for "SELECT count() = 10 FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition = '$1'"
    wait_for_look
    sql "SYSTEM DISABLE FAILPOINT smt_merges_long_idle"
}

# An OPTIMIZE of the table $1 that has a job for the parts of the partition $2, and does not end. Until then the merges in the background cannot take
# these parts.
function start_optimize()
{
    sql "SYSTEM ENABLE FAILPOINT smt_merge_selecting_task_reach_memory_limit"
    sql "SYSTEM ENABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
    sql "SYSTEM START MERGES $1"
    $CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-$2" -q "OPTIMIZE TABLE $1 PARTITION $2" > /dev/null 2>&1 &
    wait_for "SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = '$1'"
    sql "SYSTEM DISABLE FAILPOINT smt_merge_selecting_task_reach_memory_limit"
}

# SYSTEM STOP MERGES would be too late: the merge has written its part already, and would commit it.
function cancel_optimize()
{
    sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-$1' FORMAT Null"
    sql "SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
    wait
}

function show_parts()
{
    sql "SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition = '$1'"
}

function wait_for_merge()
{
    wait_for "SELECT count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition = '$1' AND level > 0"
    sql "SELECT count(), sum(k) FROM r1 WHERE p = $1"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'"
done

echo "-- somebody else was faster"
prepare 1
sql "SYSTEM ENABLE FAILPOINT smt_assign_job_conflict"
sql "SYSTEM START MERGES r1"
wait_for_look
show_parts 1
wait_for_merge 1

echo "-- an error while it chooses the parts"
prepare 2
sql "SYSTEM ENABLE FAILPOINT smt_merge_selecting_task_reach_memory_limit"
sql "SYSTEM START MERGES r1"
wait_for_look
show_parts 2
sql "SYSTEM DISABLE FAILPOINT smt_merge_selecting_task_reach_memory_limit"
wait_for_merge 2

echo "-- another replica has a job for the parts, and gives it up"
prepare 3
start_optimize r2 3
# The replica r2 must not merge these parts later.
sql "SYSTEM STOP MERGES r2"
sql "SYSTEM START MERGES r1"
wait_for_look
# The next look, caused by this insert, leaves the parts out, because they were refused a moment ago.
sql "INSERT INTO r1 SELECT 4, 1"
wait_for_look
show_parts 3
cancel_optimize 3
wait_for_merge 3
wait_for "SELECT count() = 0 FROM system.merges WHERE database = currentDatabase()"
sql "SYSTEM FLUSH LOGS part_log"
sql "SELECT DISTINCT 'merged by', table FROM system.part_log WHERE event_date >= yesterday() AND database = currentDatabase()
    AND event_type = 'MergeParts' AND error = 0 AND partition_id = '3'"

echo "-- an OPTIMIZE of this server has the parts, and is cancelled"
prepare 5
start_optimize r1 5
sql "INSERT INTO r1 SELECT 4, 2"
wait_for_look
show_parts 5
cancel_optimize 5
wait_for_merge 5

echo "-- the parts of another server are not open yet"
for table in r1 r2; do sql "SYSTEM STOP MERGES $table"; done
sql "SYSTEM ENABLE FAILPOINT smt_merges_long_idle"
sql "SYSTEM ENABLE FAILPOINT smt_open_part_fail"
for k in {1..10}; do sql "INSERT INTO r2 SELECT 6, $k"; done
wait_for "SELECT queue_size = 10 FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_merges_long_idle"
sql "SYSTEM START MERGES r1"
wait_for_look
sql "SELECT 'not open', queue_size FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
wait_for_merge 6
