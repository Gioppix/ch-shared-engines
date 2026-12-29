#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica releases the last reference to the objects of an old part and is lost before it has deleted them. The other replica has seen
# the reference before and does not look at this part again for an hour, unless the epoch of a replica is closed.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_entry"; sql "SYSTEM START CLEANUP"' EXIT

# The failpoint stops the first cleaner that comes there, also the one of a table that another test has left. Tables that are created later are
# not stopped by this.
sql "SYSTEM STOP CLEANUP"

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
            shared_merge_tree_dropped_parts_lifetime = 0, shared_merge_tree_inactive_replica_cutoff_seconds = 1,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

echo "-- the attached part uses the object of the old one"
sql "SYSTEM STOP CLEANUP r2"
sql "INSERT INTO r1 SELECT 1, number FROM numbers(10)"
sql "INSERT INTO r1 SELECT 2, number FROM numbers(10)"
sql "ALTER TABLE r1 DETACH PARTITION 1"
sql "ALTER TABLE r1 ATTACH PARTITION 1"
wait_for "SELECT count() = 1 FROM system.zookeeper WHERE path = '$path/retired'"
# The next round of `r1` reads the reference. Nothing shows when, so wait for the rounds after two more entries.
for i in 1 2; do
    sql "INSERT INTO r1 SELECT 3, $i"
    wait_for "SELECT count() <= 1 FROM system.zookeeper WHERE path = '$path/log' AND value NOT LIKE '%type: empty%'"
done
sql "SELECT p, count(), sum(k) FROM r1 GROUP BY p ORDER BY p SETTINGS enable_filesystem_cache = 0"

echo "-- r2 releases it and is lost"
sql "SYSTEM STOP CLEANUP r1"
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_pause_after_entry"
sql "ALTER TABLE r1 DROP PARTITION 1"
sql "SYSTEM START CLEANUP r2"
sql "SYSTEM WAIT FAILPOINT smt_cleaner_pause_after_entry PAUSE"
sql "SYSTEM STOP CLEANUP r2"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_entry"
sql "DETACH TABLE r2 SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/retired'"

echo "-- r1 deletes the object"
sql "SYSTEM START CLEANUP r1"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/retired'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/retired'"

# So that the audit sees both replicas.
sql "ATTACH TABLE r2"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'"
sql "SELECT p, count(), sum(k) FROM r2 GROUP BY p ORDER BY p SETTINGS enable_filesystem_cache = 0"
