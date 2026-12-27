#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The cleaner releases the last reference to the object of an old part, and the reply of Keeper gets lost. After that, nothing happens in the
# table. The cleaner has seen the reference before, but it has to look at the old part again.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_finish_cleaning_zk_fail_after_op"' EXIT

sql "CREATE TABLE t (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
        cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
        shared_merge_tree_dropped_parts_lifetime = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"

echo "-- the attached part uses the object of the old one"
sql "INSERT INTO t SELECT 1, number FROM numbers(10)"
sql "ALTER TABLE t DETACH PARTITION 1"
sql "ALTER TABLE t ATTACH PARTITION 1"
wait_for "SELECT count() = 1 FROM system.zookeeper WHERE path = '$path/retired'"
# The next round reads the reference. Nothing shows when, so wait for the rounds after two more entries.
for i in 1 2; do
    sql "INSERT INTO t SELECT 3, $i"
    wait_for "SELECT count() <= 1 FROM system.zookeeper WHERE path = '$path/log' AND value NOT LIKE '%type: empty%'"
done
sql "SELECT p, count(), sum(k) FROM t GROUP BY p ORDER BY p"

echo "-- the reply is lost"
sql "SYSTEM ENABLE FAILPOINT smt_finish_cleaning_zk_fail_after_op"
sql "ALTER TABLE t DROP PARTITION 1"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/retired'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/retired'"
sql "SELECT p, count(), sum(k) FROM t GROUP BY p ORDER BY p"
