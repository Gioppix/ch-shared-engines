#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: uses failpoints, and stops the merges of all tables
# long: as many merges as the server has slots for

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica whose pool for merges is full must not take jobs. It could not start their merges, and no other replica could do it.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function finish()
{
    sql "SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
    sql "SYSTEM START MERGES"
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
    exit 1
}

function count_jobs()
{
    # The sum, because there is no row before the first job.
    sql "SELECT sum(value) FROM system.events WHERE event = 'SharedMergeTreeMergeMutationAssignmentSuccessful'"
}

# Not from the settings, because a server with little memory makes the pool smaller than they say.
slots=$(sql "SELECT value FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolSize'")

# Of all tables, because each merge takes a slot, and those of ordinary tables would stop at the failpoint too. Tables that are created
# later are not stopped, so the tables of all system logs have to exist before.
sql "SYSTEM FLUSH LOGS /* all tables */"
sql "SYSTEM STOP MERGES"
sql "CREATE TABLE r1 (p UInt16, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "SYSTEM STOP MERGES r1"
for k in {1..10}; do sql "INSERT INTO r1 SELECT number + 1, $k FROM numbers($slots + 3)"; done

echo "-- the pool gets full"
before=$(count_jobs)
sql "SYSTEM ENABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
sql "SYSTEM START MERGES r1"
wait_for "SELECT value = $slots FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolTask'"

echo "-- each insert lets the replica look for a merge, but it takes no more jobs"
for k in {1..5}; do sql "INSERT INTO r1 VALUES (0, $k)"; done
paths=$(for ((p = 0; p <= slots + 3; ++p)); do echo -n ", '$path/jobs/$p'"; done)
sql "SELECT 'jobs', count() = $slots FROM system.zookeeper WHERE path IN (${paths#, })"
sql "SELECT 'taken', $(count_jobs) - $before = $slots"

echo "-- all parts are merged as soon as there are free slots"
sql "SYSTEM DISABLE FAILPOINT merge_mutate_task_pause_after_part_handoff"
wait_for "SELECT countIf(partition != '0') = $slots + 3 FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active"
sql "SELECT count() = 10 * ($slots + 3) + 5, sum(k) = 55 * ($slots + 3) + 15 FROM r1"

# The table stays. A merge in the background would stop at the failpoint of a later test, and that one would wait for its own merge.
sql "SYSTEM STOP MERGES r1"
