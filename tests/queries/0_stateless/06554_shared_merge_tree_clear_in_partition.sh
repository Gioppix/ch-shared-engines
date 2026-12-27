#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CLEAR ... IN PARTITION` changes nothing in the other partitions, so their parts can be detached and attached afterwards.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --alter_sync 2 --mutations_sync 2 --select_sequential_consistency 1 -q "$1" 2>&1
}

function create()
{
    for i in 1 2; do
        sql "CREATE TABLE $1_$i (p UInt64, k UInt64, c UInt64 DEFAULT 7, INDEX i c TYPE minmax) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '$i')
            PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'"
    done
    sql "INSERT INTO $1_1 SELECT 1 + number % 2, number, number + 1 FROM numbers(10)"
}

for command in "CLEAR COLUMN c" "CLEAR INDEX i"; do
    echo "-- $command"
    table=$(echo "$command" | tr ' ' '_')
    create "$table"
    sql "ALTER TABLE ${table}_1 $command IN PARTITION 1"
    sql "SELECT p, count(), sum(c) FROM ${table}_2 GROUP BY p ORDER BY p"
    for partition in 1 2; do
        sql "ALTER TABLE ${table}_1 DETACH PARTITION $partition"
        sql "ALTER TABLE ${table}_2 ATTACH PARTITION $partition"
    done
    sql "SELECT p, count(), sum(c) FROM ${table}_2 GROUP BY p ORDER BY p"
    sql "SELECT is_done, parts_to_do FROM system.mutations WHERE database = currentDatabase() AND table = '${table}_2'"
done

echo "-- with a change of the structure"
sql "ALTER TABLE CLEAR_COLUMN_c_1 CLEAR COLUMN c IN PARTITION 2, ADD COLUMN x UInt64" | grep -o -m1 BAD_ARGUMENTS
sql "SELECT count() FROM system.columns WHERE database = currentDatabase() AND name = 'x'"

echo "-- it can be killed"
create killed
for i in 1 2; do sql "SYSTEM STOP MERGES killed_$i"; done
sql "ALTER TABLE killed_1 CLEAR COLUMN c IN PARTITION 1 SETTINGS alter_sync = 0"
sql "SELECT is_done, parts_to_do FROM system.mutations WHERE database = currentDatabase() AND table = 'killed_1'"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'killed_1' FORMAT Null"
sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'killed_1'"
for i in 1 2; do sql "SYSTEM START MERGES killed_$i"; done
sql "OPTIMIZE TABLE killed_1 FINAL"
sql "SELECT p, count(), sum(c) FROM killed_2 GROUP BY p ORDER BY p"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
