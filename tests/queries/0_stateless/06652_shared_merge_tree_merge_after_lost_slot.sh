#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: uses failpoints, and stops the merges of all tables
# long: as many merges as the server has slots for

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table of another engine takes the last slot after a merge has got its job. Then the job is given up. The table must look for a merge again soon,
# also if it has found nothing to merge for a long time before.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function finish()
{
    for name in smt_merges_long_idle smt_assignment_pause_before_slot merge_mutate_task_pause_after_part_handoff; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    sql "SYSTEM START MERGES"
    # A merge in the background would stop at the failpoint of a later test, and that one would wait for its own merge.
    for table in t busy last; do sql "SYSTEM STOP MERGES $table"; done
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

function wait_for_look()
{
    wait_for "SELECT count() FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 't'
        AND log_name = 'BackgroundJobsAssignee:DataProcessing' AND delayed AND NOT scheduled AND NOT executing"
}

function wait_for_busy_slots()
{
    wait_for "SELECT value = $1 FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolTask'"
}

# Not from the settings, because a server with little memory makes the pool smaller than they say.
slots=$(sql "SELECT value FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize'")

# Tables that are created later are not stopped, so the tables of all system logs have to exist before.
sql "SYSTEM FLUSH LOGS /* all tables */"
sql "SYSTEM STOP MERGES"
wait_for_busy_slots 0
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
for table in busy last; do sql "CREATE TABLE $table (p UInt16, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k"; done
for table in t busy last; do sql "SYSTEM STOP MERGES $table"; done

sql "SYSTEM ENABLE FAILPOINT smt_merges_long_idle"
for k in {1..10}; do
    sql "INSERT INTO t SELECT $k"
    sql "INSERT INTO busy SELECT number, $k FROM numbers($slots - 1)"
    sql "INSERT INTO last SELECT 1, $k"
done
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_merges_long_idle"

echo "-- one slot is free, and the merge has a job for it"
sql "SYSTEM ENABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
sql "SYSTEM START MERGES busy"
wait_for_busy_slots "$slots - 1"
sql "SYSTEM ENABLE FAILPOINT smt_assignment_pause_before_slot"
sql "SYSTEM START MERGES t"
sql "SYSTEM WAIT FAILPOINT smt_assignment_pause_before_slot PAUSE"

echo "-- the other engine takes the slot"
sql "SYSTEM START MERGES last"
wait_for_busy_slots "$slots"
sql "SYSTEM DISABLE FAILPOINT smt_assignment_pause_before_slot"
wait_for_look
sql "SELECT 'parts', count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"

echo "-- all slots are free again"
sql "SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
wait_for "SELECT count() < 10 FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"
sql "SELECT count(), sum(k) FROM t"
