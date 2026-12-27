#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_write_manifest_fail;
        SYSTEM DISABLE FAILPOINT smt_lose_part_object;
    "
}
trap disable_failpoints EXIT

# A part with full storage is not committed if its manifest or one of its objects is not in the object storage.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test. It finds an object that
# a failed insert or merge has left behind.

function sql()
{
    # The client prints more than the message for `CORRUPTED_DATA`, even if it is expected.
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --optimize_throw_if_noop 1 -q "$1" 2>&1 \
        | grep -oE '^[0-9]+(\s[0-9]+)*$|\((FAULT_INJECTED|CORRUPTED_DATA)\)|LOGICAL_ERROR' | uniq
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
sql "INSERT INTO t SELECT number FROM numbers(10)"

echo "an insert"
sql "SYSTEM ENABLE FAILPOINT smt_write_manifest_fail"
sql "INSERT INTO t SELECT number FROM numbers(10, 10)"
sql "SYSTEM ENABLE FAILPOINT smt_lose_part_object"
sql "INSERT INTO t SELECT number FROM numbers(10, 10)"
sql "SYSTEM DISABLE FAILPOINT smt_lose_part_object"
sql "SELECT count() FROM t"
sql "INSERT INTO t SELECT number FROM numbers(10, 10)"
sql "SELECT count() FROM t"

echo "a merge"
sql "SYSTEM ENABLE FAILPOINT smt_write_manifest_fail"
sql "OPTIMIZE TABLE t"
sql "SELECT count(), uniqExact(_part) FROM t"
sql "OPTIMIZE TABLE t"
sql "SELECT count(), uniqExact(_part) FROM t"
