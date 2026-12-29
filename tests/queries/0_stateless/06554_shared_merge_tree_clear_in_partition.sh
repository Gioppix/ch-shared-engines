#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `CLEAR ... IN PARTITION` changes nothing in the other partitions, so their parts can be detached and attached afterwards. A statement that
# comes after it sees the cleared values, also if none of both was executed yet.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --alter_sync 2 --mutations_sync 2 --select_sequential_consistency 1 -q "$1" 2>&1
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"' EXIT

function create()
{
    for i in 1 2; do
        sql "CREATE TABLE $1_$i (p UInt64, k UInt64, c UInt64 DEFAULT 7, d UInt64, INDEX i c TYPE minmax) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '$i')
            PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'${2:-}"
    done
    sql "INSERT INTO $1_1 (p, k, c) SELECT 1 + number % 2, number, number + 1 FROM numbers(10)"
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

number=0
wide=", min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
for layout in "" "$wide"; do
    for next in "UPDATE c = c + 100 WHERE 1" "UPDATE d = c WHERE c < 100" "DELETE WHERE c = 7"; do
        echo "-- $next"
        table="next_$((++number))"
        create "$table" "$layout"
        for i in 1 2; do sql "SYSTEM STOP MERGES ${table}_$i"; done
        sql "ALTER TABLE ${table}_1 CLEAR COLUMN c IN PARTITION 1 SETTINGS alter_sync = 0"
        sql "SELECT 'cleared', p, count(), sum(c), countIf(c = 7) FROM ${table}_1 WHERE c IN (3, 7, 8) GROUP BY p ORDER BY p"
        sql "ALTER TABLE ${table}_1 $next SETTINGS mutations_sync = 0"
        sql "SELECT 'on the fly', p, count(), sum(c), sum(d) FROM ${table}_1 GROUP BY p ORDER BY p SETTINGS apply_mutations_on_fly = 1"
        for i in 1 2; do sql "SYSTEM START MERGES ${table}_$i"; done
        # Waits for the two before. `WHERE 0` would affect no partition, and then there is nothing to wait for.
        sql "ALTER TABLE ${table}_1 DELETE WHERE k = 100"
        sql "SELECT 'done', p, count(), sum(c), sum(d) FROM ${table}_2 GROUP BY p ORDER BY p"
    done
done

echo "-- MATERIALIZE INDEX i"
create indexed
for i in 1 2; do sql "SYSTEM STOP MERGES indexed_$i"; done
sql "ALTER TABLE indexed_1 CLEAR INDEX i IN PARTITION 1 SETTINGS alter_sync = 0"
sql "ALTER TABLE indexed_1 MATERIALIZE INDEX i SETTINGS mutations_sync = 0"
for i in 1 2; do sql "SYSTEM START MERGES indexed_$i"; done
sql "ALTER TABLE indexed_1 DELETE WHERE k = 100"
# `system.parts` has the part of another replica only when it is open. A query that reads the data waits for that.
sql "SELECT * FROM indexed_1 FORMAT Null"
sql "SELECT partition, secondary_indices_uncompressed_bytes > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'indexed_1' AND active ORDER BY partition"

echo "-- an UPDATE of the column is faster"
create race
for i in 1 2; do sql "SYSTEM STOP MERGES race_$i"; done
sql "SYSTEM ENABLE FAILPOINT smt_mutation_pause_before_commit"
sql "ALTER TABLE race_1 CLEAR COLUMN c IN PARTITION 1 SETTINGS alter_sync = 0" | grep -o -m1 'affected by mutation' &
sql "SYSTEM WAIT FAILPOINT smt_mutation_pause_before_commit PAUSE"
sql "ALTER TABLE race_2 UPDATE c = 1 WHERE 1 SETTINGS mutations_sync = 0"
sql "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"
wait
sql "SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 'race_2'"
for i in 1 2; do sql "SYSTEM START MERGES race_$i"; done

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
