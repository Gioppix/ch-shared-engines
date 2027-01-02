#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER
# long: waits until a merge gives up

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A finished merge in the background waits for a session of Keeper, but not for ever, because it holds a thread of the server.
# The tables are not dropped at the end: the merge gate checks after the test that no discarded part has left objects behind.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_merge_pause_before_commit smt_merge_resolve_fail smt_commit_merge_mutate_zk_fail_before_op \
        smt_commit_merge_mutate_zk_fail_after_op smt_join_out_of_memory merge_mutate_task_pause_after_part_handoff \
        smt_orphans_have_no_lifetime; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    sql "SYSTEM START MERGES"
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

# Ten parts in the partition $1, and no merge has started yet.
function insert()
{
    local inserts="SYSTEM STOP MERGES r1; "
    for k in {1..10}; do inserts+="INSERT INTO r1 SELECT $1, $k; "; done
    sql "$inserts"
}

# With `before`, the request for the commit is lost, with `after` the reply.
function wait_for_lost_commit()
{
    wait_for "SELECT NOT enabled FROM system.fail_points WHERE name = 'smt_commit_merge_mutate_zk_fail_$1_op'"
}

function show()
{
    for i in 1 2; do
        sql "SELECT 'r$i', count(), sum(k) FROM r$i WHERE p = $1 SETTINGS select_sequential_consistency = 1"
    done
}

# An attempt whose reply was lost together with the session leaves its objects to a sweep. It takes them only when the position of the replica
# says that the attempt has failed, and that is written with a delay.
function sweep()
{
    local start end=$((SECONDS + 120))
    start=$(sql "SELECT now64(6)")
    sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
    while ((SECONDS < end)); do
        sql "SYSTEM START CLEANUP $1; SYSTEM FLUSH LOGS text_log"
        [[ $(sql "SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time_microseconds >= '$start'
            AND position(logger_name, '$CLICKHOUSE_DATABASE.$1 ') > 0 AND message LIKE 'The sweep has deleted the objects of 1 parts%'") == 1 ]] && break
        sleep 0.5
    done
    ((SECONDS < end)) || echo "timeout: no sweep has deleted the objects"
    sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"
}

# Only the first replica merges.
for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = $((i - 1)),
            cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
done

echo "-- the request for the commit and the session are lost, and the same part is committed in the next session"
insert 1
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
sql "SYSTEM START MERGES r1"
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
uid=$(sql "SELECT extract(value, 'uid: (\\\\S+)') FROM system.zookeeper WHERE path = '$path/jobs/1'")
[[ -n "$uid" ]] || echo "no uid"
sql "SYSTEM ENABLE FAILPOINT smt_merge_resolve_fail"
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
wait_for_lost_commit before
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND position(value, '$uid') > 0"
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM DISABLE FAILPOINT smt_merge_resolve_fail"
wait_for "SELECT count() = 1 FROM system.zookeeper WHERE path = '$path/log' AND position(value, '$uid') > 0"
# The other replica has lost its session too, and it can need more time to join again.
end=$((SECONDS + 60))
until sql "SYSTEM SYNC REPLICA r2" > /dev/null; do
    ((SECONDS < end)) || { echo "timeout"; break; }
    sleep 0.1
done
show 1

# If only the reply was lost, the log has the new part, and the merge must not delete its objects.
function merge_without_session()
{
    local partition=$1 lost=$2
    insert "$partition"
    sql "SYSTEM ENABLE FAILPOINT smt_merge_resolve_fail"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_${lost}_op"
    sql "SYSTEM START MERGES r1"
    wait_for_lost_commit "$lost"
    # Not before the merge has its job. Tables of earlier tests can still be joining since the last session has ended, and after each refusal
    # all tables of the server wait before they write to Keeper again.
    sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
    sql "SYSTEM RECONNECT ZOOKEEPER"
    wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"
    sql "SYSTEM DISABLE FAILPOINT smt_merge_resolve_fail"
    wait_for "SELECT count() = 0 FROM system.merges WHERE database = currentDatabase()"
    sql "SELECT 'readonly', is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"
    sql "SELECT 'in the log', count() FROM system.zookeeper WHERE path = '$path/log' AND position(value, 'type: merge') > 0
        AND position(value, 'add: ${partition}_') > 0"
    sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
    wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
    wait_for "SELECT count() < 10 FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition = '$partition'"
    show "$partition"
}

echo "-- there is no session for a long time, so the merge ends without a result. Its request was lost"
merge_without_session 2 before
echo "-- the same, but only the reply was lost, and the table finds the new part later"
merge_without_session 3 after

start=$(sql "SELECT now()")
echo "-- many merges end while there is no session. Half of the threads may wait, and the other merges give up at once"
threads=$(sql "SELECT value FROM system.server_settings WHERE name = 'background_pool_size'")
merges=$((threads / 2 + 1))
# Of all tables, because merges of the system tables would stop at the failpoint too, and the server can have as few as 3 threads.
sql "SYSTEM STOP MERGES"
for k in {1..10}; do sql "INSERT INTO r1 SELECT 100 + number, $k FROM numbers($merges)"; done
sql "SYSTEM ENABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
sql "SYSTEM START MERGES r1"
wait_for "SELECT count() = $merges FROM system.merges WHERE database = currentDatabase() AND toUInt32OrZero(partition_id) >= 100"
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"
sql "SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
wait_for "SELECT count() = 0 FROM system.merges WHERE database = currentDatabase()"
sql "SYSTEM FLUSH LOGS part_log, text_log"
sql "SELECT 'gave up at once', countDistinct(message) FROM system.text_log WHERE event_date >= yesterday() AND event_time >= '$start'
    AND position(logger_name, '$CLICKHOUSE_DATABASE.r1') > 0 AND message LIKE '%does not wait for Keeper, because $((threads / 2)) merges%'"
sql "SELECT 'not committed', count() = $merges FROM system.part_log WHERE database = currentDatabase() AND table = 'r1'
    AND event_type = 'MergeParts' AND error != 0 AND toUInt32OrZero(partition_id) >= 100"
sql "SELECT 'waiting', value FROM system.metrics WHERE metric = 'SharedMergeTreeMergesWaitingForKeeper'"
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
wait_for "SELECT count() = $merges FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND toUInt32(partition) >= 100"
for i in 1 2; do
    sql "SELECT 'r$i', count() = 10 * $merges, sum(k) = 55 * $merges FROM r$i WHERE p >= 100 SETTINGS select_sequential_consistency = 1"
done

# The tables stay. A merge in the background would stop at the failpoint of a later test, and that one would wait for its own merge.
for table in r1 r2; do sql "SYSTEM STOP MERGES $table"; done

# The merge of the partition 2, whose request was lost.
sweep r1
