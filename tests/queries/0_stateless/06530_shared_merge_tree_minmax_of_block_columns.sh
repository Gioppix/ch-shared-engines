#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `part_minmax_index_columns = 'with_block_number_offset'`, queries skip parts by their ranges of `_block_number` and `_block_offset`.
# The number is known only at the commit. A wrong range would leave out rows without an error. So this compares the ranges on the replica
# that has written the part, on the other one and after both are loaded again, and the rows that are found with them and without.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --optimize_on_insert 1 --select_sequential_consistency 1 -q "$1" 2>&1
}

function show()
{
    for table in ${engine}_1 ${engine}_2; do
        echo "- $table"
        # `mergeTreeIndex` has the part of another replica only when it is open. A query that reads the data waits for that.
        # The third query is answered from the index alone. The next one looks for single rows by the ranges, and for all of them without.
        sql "
            SELECT * FROM $table FORMAT Null;
            SELECT DISTINCT part_name, minmax_p, minmax__block_number, minmax__block_offset
                FROM mergeTreeIndex(currentDatabase(), '$table', with_minmax = 1) ORDER BY part_name;
            SELECT min(p), max(p), count() FROM $table;
            SELECT 'row', b, o, found.c, blocks.c FROM
                (SELECT _block_number AS b, _block_offset AS o, count() AS c FROM $table GROUP BY ALL) AS blocks
            RIGHT JOIN
                (SELECT 0 AS b, 0 AS o, count() AS c FROM $table WHERE _block_number = 0 AND _block_offset = 0
                UNION ALL SELECT 3, 0, count() FROM $table WHERE _block_number = 3 AND _block_offset = 0
                UNION ALL SELECT 5, 19, count() FROM $table WHERE _block_number = 5 AND _block_offset = 19
                UNION ALL SELECT 6, 2, count() FROM $table WHERE _block_number = 6 AND _block_offset = 2) AS found
            USING (b, o) ORDER BY b;
            SELECT count() FROM $table WHERE _block_number >= 4;
            SELECT count() FROM $table WHERE _block_offset >= 10"
    done
}

for engine in Shared SharedReplacing; do
    echo "=== $engine"
    for i in 1 2; do
        sql "CREATE TABLE ${engine}_$i (p UInt8, k UInt64) ENGINE = ${engine}MergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$engine', '$i')
            PARTITION BY p ORDER BY k
            SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1,
                part_minmax_index_columns = 'with_block_number_offset', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    done
    for k in {1..5}; do sql "INSERT INTO ${engine}_1 VALUES (1, $k)"; done
    sql "INSERT INTO ${engine}_2 SELECT 1, number + 100 FROM numbers(20)"
    sql "INSERT INTO ${engine}_1 SELECT 2, number FROM numbers(3)"
    echo "-- inserted"
    show

    echo "-- merged by the replica that has inserted most parts"
    sql "OPTIMIZE TABLE ${engine}_1 PARTITION 1 FINAL"
    sql "INSERT INTO ${engine}_1 SELECT 1, number + 200 FROM numbers(3)"
    show

    echo "-- merged by the other one"
    sql "OPTIMIZE TABLE ${engine}_2 PARTITION 1 FINAL"
    show

    echo "-- loaded again"
    for i in 1 2; do
        sql "DETACH TABLE ${engine}_$i SYNC"
        sql "ATTACH TABLE ${engine}_$i"
    done
    show
done
