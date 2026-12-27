#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# What can happen between the steps of a mutation of a `SharedMergeTree`.
# The tables are not dropped at the end: the merge gate checks after the test that no discarded part has left objects behind.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
out="$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-out"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_mutation_pause_before_commit smt_insert_pause_before_send mt_mutate_task_pause_in_prepare \
        smt_commit_merge_mutate_zk_fail_after_op smt_commit_merge_mutate_zk_fail_before_op \
        smt_forget_done_mutations_early smt_snapshot_pause_after_parts; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    rm -f "$out"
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
    exit 1
}

function mutations_of()
{
    echo "FROM system.mutations WHERE database = currentDatabase() AND table = '$1'"
}

function create()
{
    for i in 1 2; do
        sql "CREATE TABLE $1$i (p UInt8, k UInt64, v UInt64) ENGINE = SharedMergeTree('$path/$1', '$i') PARTITION BY p ORDER BY k
            SETTINGS storage_policy = 's3_cache'"
    done
}

echo "-- another mutation commits first, and a partition appears"
create order
sql "INSERT INTO order1 SELECT 1, 1, 1"
sql "SYSTEM ENABLE FAILPOINT smt_mutation_pause_before_commit"
sql "ALTER TABLE order1 UPDATE v = v * 10 WHERE 1 SETTINGS mutations_sync = 2" > "$out" &
sql "SYSTEM WAIT FAILPOINT smt_mutation_pause_before_commit PAUSE"
# Does not wait: a mutation is done only when no older block number is open, and the paused one has such a number.
sql "ALTER TABLE order2 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0"
sql "INSERT INTO order2 SELECT 2, 2, 7"
sql "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"
wait
cat "$out"
for i in 1 2; do
    wait_for "SELECT count() = 2 AND min(is_done) $(mutations_of order$i)"
    sql "SELECT p, k, v FROM order$i ORDER BY p"
    sql "SELECT command, is_done $(mutations_of order$i) ORDER BY mutation_id"
done

echo "-- an insert that has begun before the mutation"
create open
sql "INSERT INTO open1 SELECT 1, 1, 1"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_send"
# It has its block number already.
sql "INSERT INTO open1 SELECT 1, 2, 2" > "$out" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_send PAUSE"
sql "ALTER TABLE open2 UPDATE v = v + 100 WHERE 1 SETTINGS mutations_sync = 0"
wait_for "SELECT sum(v) = 101 FROM open2"
# Its part is still missing, so the mutation is not done.
sql "SELECT is_done, parts_to_do $(mutations_of open2)"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send"
wait
cat "$out"
wait_for "SELECT is_done $(mutations_of open2)"
wait_for "SELECT is_done $(mutations_of open1)"
sql "SELECT k, v FROM open1 ORDER BY k"

echo "-- a mutation that cannot succeed, and the next one"
create failed
sql "INSERT INTO failed1 SELECT 1, number, number FROM numbers(3)"
sql "ALTER TABLE failed1 UPDATE v = throwIf(k = 2, 'cannot change this row') WHERE 1 SETTINGS mutations_sync = 1" | grep -oE -m1 'UNFINISHED'
sql "ALTER TABLE failed1 UPDATE v = v + 10 WHERE 1 SETTINGS mutations_sync = 0"
sql "SELECT is_done, latest_failed_part, latest_fail_reason LIKE '%cannot change this row%', latest_fail_error_code_name $(mutations_of failed1) ORDER BY mutation_id LIMIT 1"
sql "SELECT sum(v) FROM failed2"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'failed2' AND command LIKE '%throwIf%' FORMAT Null"
for i in 1 2; do
    wait_for "SELECT count() = 1 AND min(is_done) $(mutations_of failed$i)"
    sql "SELECT k, v FROM failed$i ORDER BY k"
done

echo "-- a mutation is killed while a part is rewritten"
create killed
sql "INSERT INTO killed1 SELECT 1, 1, 1"
sql "SYSTEM ENABLE FAILPOINT mt_mutate_task_pause_in_prepare"
sql "ALTER TABLE killed1 UPDATE v = 5 WHERE 1 SETTINGS mutations_sync = 0"
sql "SYSTEM WAIT FAILPOINT mt_mutate_task_pause_in_prepare PAUSE"
# One of the replicas does it.
sql "SELECT parts_in_progress_names FROM system.mutations
    WHERE database = currentDatabase() AND startsWith(table, 'killed') AND notEmpty(parts_in_progress_names)"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'killed1' FORMAT Null"
sql "SYSTEM DISABLE FAILPOINT mt_mutate_task_pause_in_prepare"
sql "ALTER TABLE killed2 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 2"
for i in 1 2; do
    sql "SELECT k, v FROM killed$i"
    sql "SELECT count(), min(is_done) $(mutations_of killed$i)"
done

echo "-- OPTIMIZE FINAL does not wait for a mutation"
create final
sql "INSERT INTO final1 SELECT 1, 1, 1"
sql "SYSTEM ENABLE FAILPOINT mt_mutate_task_pause_in_prepare"
sql "ALTER TABLE final1 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0"
sql "SYSTEM WAIT FAILPOINT mt_mutate_task_pause_in_prepare PAUSE"
id=$(sql "SELECT mutation_id $(mutations_of final1)")
sql "OPTIMIZE TABLE final1 PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 1, max_execution_time = 60" | grep -o -m1 "mutation $id is not finished for the part 1_0_0_0" | sed "s/$id/ID/"
# The new part does not need the mutation, but the old one does.
sql "INSERT INTO final1 SELECT 1, 2, 2"
sql "OPTIMIZE TABLE final2 PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 1, max_execution_time = 60" | grep -o -m1 "mutation $id is not finished for the part 1_0_0_0" | sed "s/$id/ID/"
sql "SYSTEM DISABLE FAILPOINT mt_mutate_task_pause_in_prepare"
wait_for "SELECT is_done $(mutations_of final1)"
sql "OPTIMIZE TABLE final1 PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 1"
sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'final1' AND active"
sql "SELECT k, v FROM final2 ORDER BY k"

echo "-- the reply to the commit of a part is lost, or the request"
create lost
sql "INSERT INTO lost1 SELECT 1, 1, 1"
for point in after before; do
    sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_${point}_op"
    sql "ALTER TABLE lost1 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 2"
    sql "SELECT enabled FROM system.fail_points WHERE name = 'smt_commit_merge_mutate_zk_fail_${point}_op'"
    for i in 1 2; do sql "SELECT k, v FROM lost$i"; done
done

echo "-- old mutations are forgotten, also while another one is not done"
create old
for i in 1 2; do sql "ALTER TABLE old$i MODIFY SETTING finished_mutations_to_keep = 2"; done
sql "INSERT INTO old1 SELECT 1, 1, 1"
sql "SYSTEM ENABLE FAILPOINT smt_forget_done_mutations_early"
for k in {1..5}; do sql "ALTER TABLE old1 UPDATE v = v + $k WHERE 1 SETTINGS mutations_sync = 2"; done
sql "SYSTEM STOP MERGES old1; SYSTEM STOP MERGES old2"
sql "ALTER TABLE old1 UPDATE v = v + 6 WHERE 1 SETTINGS mutations_sync = 0"
for i in 1 2; do
    wait_for "SELECT count() = 3 AND countIf(is_done) = 2 $(mutations_of old$i)"
    sql "SELECT command, is_done $(mutations_of old$i) ORDER BY mutation_id"
done
sql "SYSTEM START MERGES old1; SYSTEM START MERGES old2"
wait_for "SELECT v = 22 FROM old2"

echo "-- a mutation is finished and forgotten while a query has taken its parts already"
create query
for i in 1 2; do sql "ALTER TABLE query$i MODIFY SETTING finished_mutations_to_keep = 0"; done
sql "INSERT INTO query1 SELECT 1, 1, 1"
sql "SYSTEM STOP MERGES query1; SYSTEM STOP MERGES query2"
sql "ALTER TABLE query1 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0"
sql "SYSTEM ENABLE FAILPOINT smt_snapshot_pause_after_parts"
sql "SELECT k, v FROM query1 SETTINGS apply_mutations_on_fly = 1" > "$out" &
sql "SYSTEM WAIT FAILPOINT smt_snapshot_pause_after_parts PAUSE"
sql "SYSTEM START MERGES query1; SYSTEM START MERGES query2"
wait_for "SELECT count() = 0 $(mutations_of query1)"
sql "SYSTEM DISABLE FAILPOINT smt_snapshot_pause_after_parts"
wait
cat "$out"

# The tables stay. A merge or a mutation in the background would stop at the failpoint of a later test.
for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
