#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: many statements for two kinds of storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part that comes from another table, or is attached again, gets a new block number, but its files keep the ranges of the old numbers.
# With `part_minmax_index_columns = 'with_block_number_offset'`, queries skip parts by these ranges, so a wrong one leaves out rows.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function show()
{
    for i in 1 2; do
        table="${storage}_d$i"
        # `mergeTreeIndex` has the part of another replica only when it is open. A query that reads the data waits for that.
        # The third query compares the ranges with what the parts really have, the last one finds the rows of the last block by its range.
        sql "
            SELECT * FROM $table FORMAT Null;
            SELECT DISTINCT 'd$i', part_name, minmax__block_number, minmax__block_offset
                FROM mergeTreeIndex(currentDatabase(), '$table', with_minmax = 1) ORDER BY part_name;
            SELECT 'wrong', part, number, numbers, offset, offsets FROM
                (SELECT DISTINCT part_name AS part, minmax__block_number AS number, minmax__block_offset AS offset
                    FROM mergeTreeIndex(currentDatabase(), '$table', with_minmax = 1)) AS ranges
            JOIN
                (SELECT _part AS part, (min(_block_number), max(_block_number)) AS numbers, (min(_block_offset), max(_block_offset)) AS offsets
                    FROM $table GROUP BY part) AS rows
            USING (part) WHERE number.1 > numbers.1 OR number.2 < numbers.2 OR offset.1 > offsets.1 OR offset.2 < offsets.2;
            SELECT count() FROM $table WHERE _block_number = (SELECT max(_block_number) FROM $table)"
    done
}

for storage in packed full; do
    echo "=== $storage"
    path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$storage"
    [[ $storage == packed ]] && min_bytes='1T' || min_bytes=0
    settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '$min_bytes', min_rows_for_full_part_storage = 0,
        enable_block_number_column = 1, enable_block_offset_column = 1, part_minmax_index_columns = 'with_block_number_offset',
        shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    sql "CREATE TABLE ${storage}_s (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/s', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
    for i in 1 2; do
        sql "CREATE TABLE ${storage}_d$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/d', '$i') PARTITION BY p ORDER BY k SETTINGS $settings"
    done
    # A merged part with the numbers 0 to 2, and a part with the number 3.
    for i in {0..2}; do sql "INSERT INTO ${storage}_s SELECT 1, 10 * $i + number FROM numbers(3)"; done
    sql "OPTIMIZE TABLE ${storage}_s PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
    sql "INSERT INTO ${storage}_s SELECT 1, number + 100 FROM numbers(4)"
    for i in {1..5}; do sql "INSERT INTO ${storage}_d1 VALUES (1, $i)"; done

    echo "-- attach from another table"
    sql "ALTER TABLE ${storage}_d1 ATTACH PARTITION 1 FROM ${storage}_s"
    show
    echo "-- replace"
    sql "ALTER TABLE ${storage}_d2 REPLACE PARTITION 1 FROM ${storage}_s"
    show
    echo "-- move"
    sql "ALTER TABLE ${storage}_s MOVE PARTITION 1 TO TABLE ${storage}_d1"
    show
    echo "-- detach and attach"
    sql "ALTER TABLE ${storage}_d1 DETACH PARTITION 1"
    sql "ALTER TABLE ${storage}_d1 ATTACH PARTITION 1"
    show
    echo "-- merge"
    sql "OPTIMIZE TABLE ${storage}_d1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
    show
    echo "-- loaded again"
    for i in 1 2; do
        sql "DETACH TABLE ${storage}_d$i SYNC"
        sql "ATTACH TABLE ${storage}_d$i"
    done
    show
done
