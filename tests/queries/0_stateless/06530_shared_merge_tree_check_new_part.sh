#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A merge does not commit a part that nobody could open. Its sources stay, and the next merge does the work.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_new_part_loses_stream smt_new_part_differs_from_files smt_new_part_has_other_size_in_files smt_new_part_loses_columns_substreams; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function show()
{
    sql "SELECT count(), uniqExact(_part), groupArray(s) = arrayMap(x -> toString(x), range(20)) FROM (SELECT _part, s FROM $1 ORDER BY k)"
}

# The settings of the second table: wide parts with a blob for each file.
for table in "packed" "full, min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, min_rows_for_full_part_storage = 0, min_bytes_for_full_part_storage = 0"; do
    name=${table%%,*}
    echo "-- $name"
    sql "CREATE TABLE $name (k UInt64, s String, a Array(UInt8)) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$name', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1${table#"$name"}"
    sql "INSERT INTO $name SELECT number, toString(number), [number] FROM numbers(10)"
    sql "INSERT INTO $name SELECT number, toString(number), [number] FROM numbers(10, 10)"

    sql "SYSTEM ENABLE FAILPOINT smt_new_part_loses_stream"
    sql "OPTIMIZE TABLE $name FINAL SETTINGS optimize_throw_if_noop = 1" | grep -o -m1 'NO_FILE_IN_DATA_PART'
    sql "SYSTEM DISABLE FAILPOINT smt_new_part_loses_stream"
    show "$name"

    for failpoint in smt_new_part_differs_from_files smt_new_part_has_other_size_in_files smt_new_part_loses_columns_substreams; do
        sql "SYSTEM ENABLE FAILPOINT $failpoint"
        sql "OPTIMIZE TABLE $name FINAL SETTINGS optimize_throw_if_noop = 1" | grep -o -m1 'The file [a-z_.]* of the new part .* does not describe' | sed 's/([^)]*)/(uid)/'
        sql "SYSTEM DISABLE FAILPOINT $failpoint"
        show "$name"
    done

    sql "OPTIMIZE TABLE $name FINAL SETTINGS optimize_throw_if_noop = 1"
    show "$name"
    # Another server, or this one after a start, can open the part.
    sql "DETACH TABLE $name"
    sql "ATTACH TABLE $name"
    show "$name"
    sql "CHECK TABLE $name SETTINGS check_query_single_value_result = 1"
done
