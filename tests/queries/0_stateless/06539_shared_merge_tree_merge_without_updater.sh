#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A merge is selected on a thread of the background schedule pool, and the task that reads the log needs one too. If the selection waited
# for that task, many tables at once could take all threads of a small pool, and then none of them would ever go on. Here the task gets
# no thread at all.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT smt_updater_task_pause"
}
trap disable_failpoints EXIT

function wait_for()
{
    for _ in {1..300}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', min_age_to_force_merge_seconds = 1"
sql "SYSTEM STOP MERGES t"
sql "INSERT INTO t SELECT number FROM numbers(10)"
sql "INSERT INTO t SELECT number + 10 FROM numbers(10)"
sql "SELECT count(), sum(k) FROM t"

sql "SYSTEM ENABLE FAILPOINT smt_updater_task_pause"
sql "INSERT INTO t SELECT number + 20 FROM numbers(10)"
sql "SYSTEM WAIT FAILPOINT smt_updater_task_pause PAUSE"
sql "SYSTEM START MERGES t"
# The merge has all parts, so the log was read.
wait_for "SYSTEM FLUSH LOGS part_log; SELECT count() > 0 FROM system.part_log
    WHERE database = currentDatabase() AND table = 't' AND event_type = 'MergeParts' AND error = 0 AND read_rows = 30"
sql "SYSTEM DISABLE FAILPOINT smt_updater_task_pause"
sql "SELECT count(), sum(k) FROM t"
sql "SYSTEM STOP MERGES t"
