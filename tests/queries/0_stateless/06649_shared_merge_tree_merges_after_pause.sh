#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table that has found nothing to merge for a long time looks for a merge only every 10 minutes. It must not wait for so long if the only
# reason was that it had no session in Keeper, that Keeper takes no requests for a while, or that merges have no memory.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_merges_long_idle smt_join_out_of_memory smt_merges_no_memory; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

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

# Ten parts in the partition $1. The table has not merged anything for a long time.
function insert()
{
    sql "SYSTEM STOP MERGES t"
    sql "SYSTEM ENABLE FAILPOINT smt_merges_long_idle"
    for k in {1..10}; do sql "INSERT INTO t SELECT $1, $k"; done
    wait_for_look
    sql "SYSTEM DISABLE FAILPOINT smt_merges_long_idle"
}

function show()
{
    wait_for "SELECT count() < 10 FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active AND partition = '$1'"
    sql "SELECT count(), sum(k) FROM t WHERE p = $1"
}

for table in t other; do
    sql "CREATE TABLE $table (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/$table', '1') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache'"
done

echo "-- the table had no session at its last look"
insert 1
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "SYSTEM START MERGES t"
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
show 1

echo "-- Keeper has refused a request of another table for lack of memory"
insert 2
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "DETACH TABLE other"
sql "ATTACH TABLE other"
sql "SYSTEM START MERGES t"
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
show 2

echo "-- the merges of the server are at their memory limit"
insert 3
sql "SYSTEM ENABLE FAILPOINT smt_merges_no_memory"
sql "SYSTEM START MERGES t"
wait_for_look
sql "SYSTEM DISABLE FAILPOINT smt_merges_no_memory"
show 3
