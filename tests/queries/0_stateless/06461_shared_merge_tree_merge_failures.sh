#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# What happens to a merge if its commit fails, if its outcome is unknown, or if it cannot be committed any more.
# The tables are not dropped at the end: the merge gate checks after the test that no discarded part has left objects behind.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_commit_merge_mutate_zk_fail_before_op smt_commit_merge_mutate_zk_fail_after_op smt_merge_pause_before_commit smt_merge_resolve_fail smt_assign_job_conflict smt_merge_memory_limit; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function expect()
{
    local error=$1
    shift
    local output
    output=$("$@" 2>&1)
    grep -o -m1 "($error)" <<< "$output" || echo "expected $error, got: $output"
}

# New rows in three parts of a new partition, so that no part of an earlier case takes part.
function insert()
{
    for i in 1 2 3; do sql "INSERT INTO r1 VALUES ($1, $i)"; done
    sql "SYSTEM SYNC REPLICA r2"
}

function show()
{
    sql "SYSTEM SYNC REPLICA r2"
    for table in r1 r2; do
        sql "SELECT '$table', count(), sum(k), arraySort(groupUniqArray(_part)) FROM $table WHERE p = $1"
    done
    # Each merge that was committed has exactly one entry, and no job stays behind.
    sql "SELECT 'merges', countSubstrings(value, 'merge') > 0 AS is_merge, count() FROM system.zookeeper WHERE path = '$path/t/log' AND is_merge AND position(value, '$1_0_') > 0 GROUP BY is_merge"
    sql "SELECT 'jobs', count() FROM system.zookeeper WHERE path = '$path/t/jobs/$1'"
}

function start_merge()
{
    # shellcheck disable=SC2086
    timeout 120 $CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-$1" -q "OPTIMIZE TABLE r1 PARTITION $1 SETTINGS optimize_throw_if_noop = 1" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge" 2>&1 &
}

function start_paused_merge()
{
    sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
    start_merge "$1"
    sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
}

# The error and the reason of the merge that runs in the background.
function finish_merge()
{
    wait
    grep -o -m1 'was stopped\|Keeper has refused it\|Unknown whether the merge' "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge" || echo "unexpected: $(cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge")"
    rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge"
}

function finish_paused_merge()
{
    sql "SYSTEM NOTIFY FAILPOINT smt_merge_pause_before_commit"
    finish_merge
    sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
}

function remove_jobs()
{
    for job in $(sql "SELECT name FROM system.zookeeper WHERE path = '$path/t/jobs/$1'"); do
        $CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/t/jobs/$1/$job'"
    done
}

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/t', '$i') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'"
done

echo "-- the request is lost, so the same part is sent again"
insert 1
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op"
sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
show 1

echo "-- the same, and while the part gets its second job, another job is assigned in the partition"
insert 7
start_paused_merge 7
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op"
sql "SYSTEM ENABLE FAILPOINT smt_assign_job_conflict"
sql "SYSTEM NOTIFY FAILPOINT smt_merge_pause_before_commit"
wait
cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
show 7
echo "-- another job is assigned while the parts are selected"
insert 8
sql "SYSTEM ENABLE FAILPOINT smt_assign_job_conflict"
sql "OPTIMIZE TABLE r1 PARTITION 8 SETTINGS optimize_throw_if_noop = 1"
show 8

echo "-- the reply is lost, so the merge is not repeated"
insert 2
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
sql "OPTIMIZE TABLE r1 PARTITION 2 SETTINGS optimize_throw_if_noop = 1"
show 2

echo "-- the memory limit is reached after the commit is proven, and that is no error"
insert 9
sql "SYSTEM ENABLE FAILPOINT smt_merge_memory_limit"
sql "OPTIMIZE TABLE r1 PARTITION 9 SETTINGS optimize_throw_if_noop = 1"
show 9

echo "-- all jobs are removed during the merge"
insert 3
start_paused_merge 3
remove_jobs 3
# The same server cannot start the same merge until the first one has ended.
expect CANNOT_ASSIGN_OPTIMIZE sql "OPTIMIZE TABLE r1 PARTITION 3 SETTINGS optimize_throw_if_noop = 1"
finish_paused_merge
show 3
sql "OPTIMIZE TABLE r1 PARTITION 3 SETTINGS optimize_throw_if_noop = 1"
show 3

echo "-- the inputs are gone during the merge"
insert 4
start_paused_merge 4
remove_jobs 4
sql "OPTIMIZE TABLE r2 PARTITION 4 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM SYNC REPLICA r1"
finish_paused_merge
show 4

echo "-- while a merge runs, its inputs are taken"
insert 5
start_paused_merge 5
expect CANNOT_ASSIGN_OPTIMIZE sql "OPTIMIZE TABLE r2 PARTITION 5 SETTINGS optimize_throw_if_noop = 1"
echo "-- the query is killed"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-5' ASYNC FORMAT Null"
finish_paused_merge
show 5
sql "OPTIMIZE TABLE r2 PARTITION 5 SETTINGS optimize_throw_if_noop = 1"
show 5

echo "-- the merge is committed, but its query is killed before it learns that, so nothing is deleted"
insert 6
sql "SYSTEM ENABLE FAILPOINT smt_merge_resolve_fail"
# The memory limit must not hide that the outcome is unknown.
sql "SYSTEM ENABLE FAILPOINT smt_merge_memory_limit"
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
start_merge 6
for _ in {1..300}; do
    [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/t/parts' AND name = '6_0_2_1'") == 1 ]] && break
    sleep 0.1
done
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-6' ASYNC FORMAT Null"
finish_merge
sql "SYSTEM DISABLE FAILPOINT smt_merge_resolve_fail"
show 6
# Without the caches of this server, so that the objects are read.
sql "SYSTEM DROP FILESYSTEM CACHE"
sql "DETACH TABLE r2"
sql "ATTACH TABLE r2"
sql "SELECT sum(k) FROM r2 WHERE p = 6"
