#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `FINAL`, a part may not be left out by the range of `_block_number` before the rows are merged, because the newer version of a row is in
# another part. Each replica knows the exact ranges of other parts, so both are asked. Without pruning, the answers have to be the same.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 "${@:2}" -q "$1" 2>&1
}

function show()
{
    for i in 1 2; do
        for pruning in 1 0; do
            sql "SELECT 'replica $i', groupArray((k, v)) FROM (SELECT k, v FROM t${n}_$i FINAL WHERE _block_number = 0 ORDER BY k)
                SETTINGS use_partition_pruning = $pruning"
        done
    done
}

n=0
for key in "PARTITION BY p ORDER BY (p, k)" "ORDER BY k"; do
    for optimize_on_insert in 0 1; do
        echo "=== $key, optimize_on_insert = $optimize_on_insert"
        n=$((n + 1))
        for i in 1 2; do
            sql "CREATE TABLE t${n}_$i (p UInt8, k UInt64, v String)
                ENGINE = SharedReplacingMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t$n', '$i') $key
                SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1,
                    part_minmax_index_columns = 'with_block_number_offset', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
        done
        sql "INSERT INTO t${n}_1 VALUES (1, 1, 'old'), (1, 2, 'old')" --optimize_on_insert "$optimize_on_insert"
        sql "INSERT INTO t${n}_1 VALUES (1, 1, 'new')" --optimize_on_insert "$optimize_on_insert"
        show
        echo "-- the two older parts are merged"
        sql "OPTIMIZE TABLE t${n}_2 FINAL"
        sql "INSERT INTO t${n}_1 VALUES (1, 2, 'new')" --optimize_on_insert "$optimize_on_insert"
        show
    done
done
