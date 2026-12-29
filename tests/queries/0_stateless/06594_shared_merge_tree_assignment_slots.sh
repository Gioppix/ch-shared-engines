#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: uses failpoints, and stops the merges of all tables
# long: more tables than the server has slots for merges

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Many tables that have something to merge do not create more jobs than the pool has free slots, although a merge takes its slot only after its
# job was created. A job without a slot is given up, and until then no other replica can take its parts.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

# The same statement for each table, with its name instead of `TABLE`.
function for_all()
{
    local queries=""
    for ((i = 1; i <= tables; ++i)); do queries+="${1//TABLE/t$i};"; done
    sql "$queries"
}

function finish()
{
    sql "SYSTEM DISABLE FAILPOINT smt_assignment_pause_before_slot"
    sql "SYSTEM START MERGES"
    # A merge in the background would stop at the failpoint of a later test, and that one would wait for its own merge.
    for_all "SYSTEM STOP MERGES TABLE"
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
tables=$((slots + 5))

# Each merge takes a slot, also one of an ordinary table. Tables that are created later are not stopped, so the tables of all system logs have to
# exist before.
sql "SYSTEM FLUSH LOGS /* all tables */"
sql "SYSTEM STOP MERGES"
wait_for "SELECT value = 0 FROM system.metrics WHERE metric = 'BackgroundMergesAndMutationsPoolTask'"
for_all "CREATE TABLE TABLE (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/TABLE', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache'"
for_all "SYSTEM STOP MERGES TABLE"
for_all "INSERT INTO TABLE SELECT number FROM numbers(10) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_threads = 1"
sql "SELECT 'parts for each table', min(c), max(c) FROM (SELECT count() AS c FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table)"

echo "-- there are as many jobs as slots"
before=$(count_jobs)
sql "SYSTEM ENABLE FAILPOINT smt_assignment_pause_before_slot"
for_all "SYSTEM START MERGES TABLE"
# Each commit lets its table look for a merge.
for_all "INSERT INTO TABLE VALUES (10)"
wait_for "SELECT sum(value) - $before >= $slots FROM system.events WHERE event = 'SharedMergeTreeMergeMutationAssignmentSuccessful'"
sleep 5
sql "SELECT 'more jobs than slots', $(count_jobs) - $before - $slots"

echo "-- the places are given back, and all tables merge"
sql "SYSTEM DISABLE FAILPOINT smt_assignment_pause_before_slot"
wait_for "SELECT uniqExact(table) = $tables FROM system.parts WHERE database = currentDatabase() AND active AND level > 0"
sql "SELECT 'rows', count() = 11 * $tables FROM merge(currentDatabase(), '^t[0-9]+$')"
