#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The task that finds out which mutations are done sleeps while the replica has no session. The next session has to wake it, also if
# nothing else happens in the table. Otherwise the mutation would never be done on this replica, and each later ALTER would wait for it.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
failpoints="smt_join_out_of_memory smt_session_pause_before_joined smt_insert_pause_before_send"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in $failpoints; do sql "SYSTEM DISABLE FAILPOINT $name"; done
}
trap disable_failpoints EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
    exit 1
}

function wait_until_task_sleeps()
{
    wait_for "SELECT count() = 0 FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 'r1'
        AND log_name LIKE '%mutations)' AND (scheduled OR delayed OR executing)"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64, v UInt64) ENGINE = SharedMergeTree('$path', 'r$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache'"
done

echo "-- the same epoch goes on in a new session"
# The insert has a lower block number than the mutation, so the mutation is not done, although there is no part that it has to change.
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_send"
sql "INSERT INTO r2 VALUES (1, 1)" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_send PAUSE"
sql "ALTER TABLE r1 UPDATE v = 2 WHERE 1 SETTINGS mutations_sync = 0"
sql "SELECT 'before', is_done, parts_to_do FROM system.mutations WHERE database = currentDatabase() AND table = 'r1'"
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"
wait_until_task_sleeps
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r1'"
echo "done"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send"
wait
sql "SELECT * FROM r1 SETTINGS select_sequential_consistency = 1"

echo "-- a new epoch. Its parts are there a moment before the session"
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "DETACH TABLE r1"
# The first attempt to join fails, so the next one happens in the background.
sql "ATTACH TABLE r1"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause_before_joined"
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
# Not `SYSTEM WAIT FAILPOINT`, because another table can be there first.
wait_for "SELECT count() = 1 FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active"
wait_until_task_sleeps
sql "SELECT 'before', is_done, parts_to_do FROM system.mutations WHERE database = currentDatabase() AND table = 'r1'"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause_before_joined"
wait_for "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r1'"
echo "done"

# Needs that the mutation is done.
sql "ALTER TABLE r1 RENAME COLUMN v TO w SETTINGS alter_sync = 2"
sql "SELECT k, w FROM r1"
