#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement that adds several parts ends without knowing whether it was committed. The table finds it out later, for all parts together.
# If it was not committed, the objects of all copies are deleted. The audit after the tests would find them.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function expect()
{
    sql "$2" | grep -o -m1 "$1" || echo "no $1: $2"
}

function cleanup()
{
    sql "SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_before_op; SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome" > /dev/null
}
trap cleanup EXIT

function count_unresolved()
{
    sql "SELECT sum(unresolved_attempts) FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'r1'"
}

function show()
{
    for i in 1 2; do
        sql "SELECT 'replica $i', count(), sum(k), uniqExact(_part) FROM r$i SETTINGS enable_filesystem_cache = 0"
    done
    sql "SELECT 'detached', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'r1'"
}

# The outcome stays unknown as long as the failpoint is enabled.
function lose()
{
    sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_$1_op"
    expect "${3:-The statement can be repeated}" "$2 SETTINGS keeper_max_retries = 0"
    echo "$(count_unresolved) unknown"
    sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
    for _ in {1..600}; do
        [[ $(count_unresolved) == 0 ]] && break
        sleep 0.1
    done
    echo "$(count_unresolved) unknown"
    show
}

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "CREATE TABLE source (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "SYSTEM STOP MERGES source"
for i in 1 2 3; do sql "INSERT INTO source SELECT 10 * $i + number FROM numbers(10)"; done
sql "INSERT INTO r1 VALUES (1000)"
show

echo "-- the request to replace the partition is lost"
lose before "ALTER TABLE r1 REPLACE PARTITION ID 'all' FROM source"
echo "-- the reply is lost"
lose after "ALTER TABLE r1 REPLACE PARTITION ID 'all' FROM source"

echo "-- the request to detach three parts is lost"
lose before "ALTER TABLE r1 DETACH PARTITION ID 'all'"
echo "-- the reply is lost"
lose after "ALTER TABLE r1 DETACH PARTITION ID 'all'"

echo "-- nothing is left over from them"
sql "ALTER TABLE r1 ATTACH PARTITION ID 'all'"
sql "ALTER TABLE r1 REPLACE PARTITION ID 'all' FROM source"
show

echo "-- to repeat ATTACH PARTITION FROM would add the rows again if only its reply was lost"
lose before "ALTER TABLE r1 ATTACH PARTITION ID 'all' FROM source" "look at the partition first"
lose after "ALTER TABLE r1 ATTACH PARTITION ID 'all' FROM source" "look at the partition first"

# The audit after the tests expects only objects of `SharedMergeTree` in the bucket.
sql "DROP TABLE source SYNC"
# `SYNC` does not wait until the objects are deleted, and the audit would find them.
sql "SYSTEM WAIT BLOBS CLEANUP 's3_cache'"
