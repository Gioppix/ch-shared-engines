#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A merge belongs to the epoch of its replica and not to the session, so it survives a new session, although its job does not. And
# a merge that nobody waits for any more does not hold up the other replicas.
# The tables are not dropped at the end: the merge gate checks after the test that no discarded part has left objects behind.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
result="$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_merge_pause_before_commit smt_updater_pause smt_merge_resolve_fail smt_commit_merge_mutate_zk_fail_before_op smt_commit_merge_mutate_zk_fail_after_op; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# New rows in three parts of a new partition, so that no part of an earlier case takes part.
function insert()
{
    sql "INSERT INTO r1 SELECT $1, 1; INSERT INTO r1 SELECT $1, 2; INSERT INTO r1 SELECT $1, 3; SYSTEM SYNC REPLICA r2"
}

function start_merge()
{
    # shellcheck disable=SC2086
    timeout 120 $CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-$1" -q "OPTIMIZE TABLE r1 PARTITION $1 SETTINGS optimize_throw_if_noop = 1, max_execution_time = ${2:-0}" > "$result" 2>&1 &
}

# As soon as the job of the lost merge is gone, a merge in the background can be faster.
function merge_on_r2()
{
    for _ in {1..600}; do
        sql "OPTIMIZE TABLE r2 PARTITION $1" > /dev/null
        [[ $(sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition_id = '$1'") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: merge of the partition $1"
}

# A replica looks writable until it has noticed that its session is gone. Only an answer of Keeper proves that it has a new one.
function wait_until_joined()
{
    local output
    for _ in {1..600}; do
        output=$(sql "SYSTEM SYNC REPLICA $1") && return
        sleep 0.1
    done
    echo "timeout: $output"
}

# The job is an ephemeral node, so it goes with the session.
function reconnect()
{
    local epochs
    epochs=$(sql "SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$path/epochs'")
    sql "SYSTEM RECONNECT ZOOKEEPER"
    # `wait_until_joined` needs the updater. Whoever waited for it in the old session gets an error in any case.
    sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
    wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/jobs/$1'"
    wait_until_joined r1
    wait_until_joined r2
    [[ $(sql "SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$path/epochs'") == "$epochs" ]] || echo "the epochs have changed"
}

function show()
{
    # Each merge that was committed has exactly one entry, and no job stays behind.
    sql "
        SYSTEM SYNC REPLICA r1;
        SYSTEM SYNC REPLICA r2;
        SELECT 'r1', count(), sum(k), arraySort(groupUniqArray(_part)) FROM r1 WHERE p = $1;
        SELECT 'r2', count(), sum(k), arraySort(groupUniqArray(_part)) FROM r2 WHERE p = $1;
        SELECT 'merges', countIf(countSubstrings(value, 'merge') > 0 AND position(value, '$1_0_') > 0) FROM system.zookeeper WHERE path = '$path/log';
        SELECT 'jobs', count() FROM system.zookeeper WHERE path = '$path/jobs/$1'"
}

for i in 1 2; do
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

echo "-- the session is lost before the commit, so the finished part is committed with a new job"
insert 1
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
start_merge 1
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
reconnect 1
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
wait
cat "$result"
show 1

echo "-- the next session is lost too, while the merge asks for its new job"
insert 8
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
start_merge 8
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
reconnect 8
# Before it selects its sources again, the merge waits until the log is applied.
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
sql "SYSTEM WAIT FAILPOINT smt_updater_pause PAUSE"
reconnect 8
wait
cat "$result"
show 8

echo "-- the session is lost before the commit, but the other replica has merged the parts in the meantime"
insert 2
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
start_merge 2
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
reconnect 2
merge_on_r2 2
sql "SYSTEM SYNC REPLICA r1"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
wait
grep -o -m1 'was stopped' "$result" || cat "$result"
show 2

echo "-- the request is lost, and the query is killed before it knows that. The other replica can merge the parts soon"
insert 3
sql "SYSTEM ENABLE FAILPOINT smt_merge_resolve_fail"
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op"
start_merge 3
wait_for "SELECT NOT enabled FROM system.fail_points WHERE name = 'smt_commit_merge_mutate_zk_fail_before_op'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/jobs/3'"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-3' ASYNC FORMAT Null"
wait
grep -o -m1 'UNKNOWN_STATUS_OF_TRANSACTION' "$result" || cat "$result"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/jobs/3'"
merge_on_r2 3
show 3

echo "-- the request is lost, and the table is detached before the merge knows that. The table still finds it out and deletes the objects"
insert 4
start=$(sql "SELECT now64(6)")
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op"
start_merge 4
wait_for "SELECT NOT enabled FROM system.fail_points WHERE name = 'smt_commit_merge_mutate_zk_fail_before_op'"
sql "DETACH TABLE r1"
wait
grep -o -m1 'UNKNOWN_STATUS_OF_TRANSACTION' "$result" || cat "$result"
sql "SYSTEM FLUSH LOGS text_log"
sql "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time_microseconds >= '$start'
    AND position(logger_name, '$CLICKHOUSE_DATABASE.r1') > 0 AND message LIKE 'The commit of the part % has failed, and this is final%'"
sql "ATTACH TABLE r1"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
merge_on_r2 4
show 4

echo "-- the request is lost, and the query has no time left to find that out"
insert 5
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op"
start_merge 5 10
wait
grep -o -m1 'UNKNOWN_STATUS_OF_TRANSACTION' "$result" || cat "$result"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/jobs/5'"
merge_on_r2 5
show 5

echo "-- the reply is lost, and then the entry disappears from Keeper. Nobody can say what has happened, so the query does not go on asking"
insert 6
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
start_merge 6
wait_for "SELECT NOT enabled FROM system.fail_points WHERE name = 'smt_commit_merge_mutate_zk_fail_after_op'"
wait_for "SELECT countIf(countSubstrings(value, 'merge') > 0 AND position(value, '6_0_') > 0) = 1 FROM system.zookeeper WHERE path = '$path/log'"
entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' AND name = '$entry'")
# There has to be a later entry, or it would only look as if the merge was not committed.
sql "INSERT INTO r2 SELECT 7, 1; SYSTEM SYNC REPLICA r1"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/log/$entry'"
sql "SYSTEM DISABLE FAILPOINT smt_merge_resolve_fail"
wait
grep -o -m1 'UNKNOWN_STATUS_OF_TRANSACTION' "$result" || cat "$result"
# This has to be the last case: Keeper counts the new node too, so the log would have a gap before the next entry.
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/log/$entry' '$record'"
show 6

rm "$result"
