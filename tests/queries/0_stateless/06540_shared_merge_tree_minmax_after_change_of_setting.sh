#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The first request of an insert gets no answer, so the second one has another block number, and `part_minmax_index_columns` is off just for
# this one. The part must not keep the range of the first block number, or queries leave out its rows as soon as the setting is on again.

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve;
    "
}
trap disable_failpoints EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function show()
{
    for table in t1 t2; do
        # `groupArray` reads the rows, an aggregate like `max` is answered from the index.
        for block in $(sql "SELECT arrayJoin(arraySort(groupUniqArray(_block_number))) FROM $table"); do
            sql "SELECT '$table', count(), sum(k) FROM $table WHERE _block_number = $block"
        done
    done
}

for i in 1 2; do
    sql "CREATE TABLE t$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1,
            part_minmax_index_columns = 'with_block_number_offset', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_resolve"
sql "INSERT INTO t1 VALUES (1, 10)" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_resolve PAUSE"
sql "ALTER TABLE t1 MODIFY SETTING part_minmax_index_columns = 'partition_key_only'"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_resolve"
wait
sql "ALTER TABLE t1 MODIFY SETTING part_minmax_index_columns = 'with_block_number_offset'"
show

echo "-- after a merge on the same replica"
sql "INSERT INTO t1 VALUES (1, 100)"
sql "OPTIMIZE TABLE t1 FINAL"
show
