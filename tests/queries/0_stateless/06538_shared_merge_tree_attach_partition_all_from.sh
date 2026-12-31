#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# Otherwise the output of a statement has the warnings of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Several threads copy the parts of a partition. The new parts must keep the order of the old ones, because this engine keeps the last row
# with a key.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function show()
{
    sql "SELECT p, uniqExact(_part), max(v), groupArray(v) = arraySort(groupArray(v)) AS is_sorted FROM
            (SELECT p, v, _part FROM $1 WHERE k = 0 ORDER BY p, _block_number) GROUP BY p ORDER BY p SETTINGS max_threads = 1;
        SELECT p, count(), min(v), max(v) FROM $1 FINAL GROUP BY p ORDER BY p"
}

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
columns="p UInt8, k UInt64, v UInt64, s String"
settings="min_bytes_for_full_part_storage = 1, min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0"
shared="$settings, storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, enable_block_number_column = 1"
sql "CREATE TABLE source ($columns) ENGINE = ReplacingMergeTree PARTITION BY p ORDER BY (p, k) SETTINGS $settings"
sql "SYSTEM STOP MERGES source"
for table in t moved; do
    sql "CREATE TABLE $table ($columns) ENGINE = SharedReplacingMergeTree('$path/$table', '1') PARTITION BY p ORDER BY (p, k) SETTINGS $shared"
done
# The first parts are the largest ones, so that their copies end last.
for i in {1..12}; do
    query+="INSERT INTO source SELECT 1 + number % 3, intDiv(number, 3), $i, randomPrintableASCII(1000) FROM numbers(3 * intDiv(6000, $i * $i));"
done
sql "$query"

echo "-- all partitions"
sql "ALTER TABLE t ATTACH PARTITION ALL FROM source SETTINGS max_threads = 16"
show t
echo "-- the same with one thread"
sql "ALTER TABLE t DROP PARTITION ALL"
sql "ALTER TABLE t ATTACH PARTITION ALL FROM source SETTINGS max_threads = 1"
show t
echo "-- move"
sql "ALTER TABLE t MOVE PARTITION 2 TO TABLE moved SETTINGS max_threads = 16"
show moved

echo "-- the statement ends in the middle"
sql "ALTER TABLE t DROP PARTITION ALL"
query_id="$CLICKHOUSE_DATABASE-attach-all"
sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "ALTER TABLE t ATTACH PARTITION ALL FROM source" 2>&1 |
    grep -oE "QUERY_WAS_CANCELLED|These partitions were attached before the error, do not attach them again: [0-9]*" | sort -u &
sql "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE"
sql "KILL QUERY WHERE query_id = '$query_id' ASYNC FORMAT Null"
sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit"
wait
sql "SELECT p, uniqExact(_part) FROM t GROUP BY p ORDER BY p"

echo "-- an error after the commit of the first partition"
sql "ALTER TABLE t DROP PARTITION ALL"
sql "SYSTEM ENABLE FAILPOINT smt_partition_fail_after_acknowledge"
sql "ALTER TABLE t ATTACH PARTITION ALL FROM source" |
    grep -oE "FAULT_INJECTED|These partitions were attached before the error, do not attach them again: [0-9]*" | sort -u
sql "SYSTEM DISABLE FAILPOINT smt_partition_fail_after_acknowledge"
sql "SELECT p, uniqExact(_part) FROM t GROUP BY p ORDER BY p"

echo "-- nothing to attach, and refused"
sql "TRUNCATE TABLE source"
sql "ALTER TABLE t ATTACH PARTITION ALL FROM source"
sql "ALTER TABLE t REPLACE PARTITION ALL FROM source" | grep -o -m1 SUPPORT_IS_DISABLED
# The audit after the tests knows only `SharedMergeTree`.
sql "DROP TABLE source SYNC"
