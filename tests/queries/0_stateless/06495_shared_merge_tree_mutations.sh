#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation of a `SharedMergeTree` rewrites each part once, on any of the replicas, and all of them read the result.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test. A copied object that
# was forgotten, or one that still belongs to the source, would be found there.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --mutations_sync 2 --lightweight_deletes_sync 2 --allow_nondeterministic_mutations 0 --enable_lightweight_update 0 -q "$1" 2>&1
}

function show()
{
    for i in 1 2; do
        sql "SELECT '$1$i', p, count(), sum(k), sum(v), uniqExact(s) FROM $1$i GROUP BY p ORDER BY p"
    done
}

function mutate()
{
    echo "-- $2"
    sql "$2"
    show "$1"
}

function run()
{
    local t=$1
    echo "-- $t parts"
    for i in 1 2; do
        sql "CREATE TABLE $t$i (p UInt8, k UInt64, v UInt64, s String, INDEX i v TYPE minmax GRANULARITY 1,
                PROJECTION pr (SELECT s, sum(v) GROUP BY s))
            ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$t', '$i') PARTITION BY p ORDER BY k
            SETTINGS storage_policy = 's3_cache', index_granularity = 10, lightweight_mutation_projection_mode = 'rebuild', $2"
    done
    sql "INSERT INTO ${t}1 SELECT 1, number, 0, toString(number % 3) FROM numbers(50)"
    sql "INSERT INTO ${t}2 SELECT 1, number + 50, 0, toString(number % 3) FROM numbers(50)"
    sql "INSERT INTO ${t}1 SELECT 2, number + 100, 0, toString(number % 3) FROM numbers(50)"

    # The second partition does not change, so its part is a copy.
    mutate "$t" "ALTER TABLE ${t}1 UPDATE v = k + 1 WHERE k < 70"
    sql "SELECT s, sum(v) FROM ${t}2 GROUP BY s ORDER BY s SETTINGS force_optimize_projection = 1"
    sql "SELECT count() FROM ${t}2 WHERE v = 1 SETTINGS force_data_skipping_indices = 'i'"
    mutate "$t" "ALTER TABLE ${t}2 DELETE IN PARTITION 1 WHERE k % 2 = 0"
    mutate "$t" "ALTER TABLE ${t}1 UPDATE v = v * 2 WHERE 1, DELETE WHERE k = 101"
    mutate "$t" "DELETE FROM ${t}2 WHERE k = 1 OR k = 102"
    mutate "$t" "ALTER TABLE ${t}2 MATERIALIZE INDEX i"
    # No row is left, so there is an empty part.
    mutate "$t" "ALTER TABLE ${t}1 DELETE WHERE p = 2"
    sql "ALTER TABLE ${t}1 UPDATE v = rand() WHERE 1" | grep -o -m1 'BAD_ARGUMENTS'
    sql "ALTER TABLE ${t}1 DELETE WHERE k IN (SELECT 1)" | grep -o -m1 'BAD_ARGUMENTS'

    echo "-- affected rows"
    # Each part is mutated once, and the replica that has done it counts its rows. `DETACH` forgets them.
    sql "SELECT groupArray(rows) FROM (SELECT sum(affected_rows) AS rows FROM system.mutations
        WHERE database = currentDatabase() AND table IN ('${t}1', '${t}2') GROUP BY mutation_id, command ORDER BY mutation_id, command)"

    echo "-- a new process and a merge read the results"
    sql "INSERT INTO ${t}2 SELECT 1, 1000, 1000, 'new'"
    sql "DETACH TABLE ${t}2"
    sql "ATTACH TABLE ${t}2"
    show "$t"
    sql "OPTIMIZE TABLE ${t}2 FINAL"
    show "$t"
    for i in 1 2; do
        sql "CHECK TABLE $t$i SETTINGS check_query_single_value_result = 1"
        sql "SELECT count(), countIf(is_done), sum(parts_to_do), max(latest_fail_reason) FROM system.mutations
            WHERE database = currentDatabase() AND table = '$t$i'"
    done
}

run packed "min_bytes_for_full_part_storage = 1000000000"
run full "min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"

# The tables stay. A merge or a mutation in the background would stop at the failpoint of a later test.
for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
