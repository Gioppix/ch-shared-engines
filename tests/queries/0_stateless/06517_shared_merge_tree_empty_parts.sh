#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation that deletes all rows of a part leaves an empty part. It is removed in the background by a merge that adds nothing.
# The table is not dropped at the end: the merge gate checks after the test that no empty part has left objects behind.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --mutations_sync 2 -q "$1" 2>&1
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

function show()
{
    for i in 1 2; do
        sql "SELECT 't$i', p, count(), sum(k) FROM t$i GROUP BY p ORDER BY p"
        sql "SELECT 't$i', name, rows FROM system.parts WHERE database = currentDatabase() AND table = 't$i' AND active ORDER BY name"
    done
}

function show_merges()
{
    sql "SELECT 'merge', extract(value, 'remove: (\\S+)'), countSubstrings(value, '\nremove: '), countSubstrings(value, '\nadd: ')
        FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: merge%' ORDER BY name"
}

# The parts are too large for merges of several parts.
for i in 1 2; do
    sql "CREATE TABLE t$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', remove_empty_parts = 0, max_bytes_to_merge_at_max_space_in_pool = 1,
            max_bytes_to_merge_at_min_space_in_pool = 1, min_age_to_force_merge_seconds = 0,
            cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
done
sql "INSERT INTO t1 SELECT 1, number FROM numbers(10)"
sql "INSERT INTO t1 SELECT 2, number FROM numbers(10)"
sql "INSERT INTO t1 SELECT 2, number + 10 FROM numbers(10)"
sql "INSERT INTO t1 SELECT 3, number FROM numbers(10)"

echo "-- the settings say that empty parts stay"
sql "ALTER TABLE t1 DELETE WHERE p = 1 OR (p = 2 AND k >= 10)"
# A replica looks for empty parts before it looks for parts to mutate.
sql "ALTER TABLE t1 DELETE WHERE p = 3 AND k = 0"
sql "ALTER TABLE t1 MODIFY SETTING empty_parts_lifetime = 1000000, remove_empty_parts = 1"
sql "ALTER TABLE t1 DELETE WHERE p = 3 AND k = 1"
show
show_merges

echo "-- they are removed, and the part with rows in the same partition stays"
sql "ALTER TABLE t1 MODIFY SETTING empty_parts_lifetime = 0"
for i in 1 2; do
    wait_for "SELECT count() = 0 FROM system.parts WHERE database = currentDatabase() AND table = 't$i' AND active AND rows = 0"
done
show
show_merges | sort

echo "-- a repeated insert is still suppressed, and a new one is not"
sql "INSERT INTO t2 SELECT 1, number FROM numbers(10)"
sql "SELECT count() FROM t1 WHERE p = 1"
sql "INSERT INTO t2 SELECT 1, number + 100 FROM numbers(10)"
show

for i in 1 2; do sql "SYSTEM STOP MERGES t$i"; done
