#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two statements replace the same partition at the same time, for example because a client has given up and repeats its statement.
# The rows of only one of them may stay, also if the partition was never used before.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function show()
{
    for i in 1 2; do
        sql "SELECT 'replica $i', count(), uniqExact(k) FROM r$i WHERE p = $1 SETTINGS enable_filesystem_cache = 0"
    done
}

# The first statement has looked at the partition and has no block numbers yet. Meanwhile the other one is executed on another replica.
function replace_beside()
{
    sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_block_numbers"
    sql "ALTER TABLE r1 REPLACE PARTITION $1 FROM source" &
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_block_numbers PAUSE" || echo "timeout"
    sql "$2"
    sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_block_numbers"
    wait
    show "$1"
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_block_numbers" > /dev/null' EXIT

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "CREATE TABLE source (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k"
sql "INSERT INTO source SELECT number % 4, number FROM numbers(40)"

echo "-- never used, beside REPLACE"
replace_beside 0 "ALTER TABLE r2 REPLACE PARTITION 0 FROM source"
echo "-- never used, beside DROP"
replace_beside 1 "ALTER TABLE r2 DROP PARTITION 1"
echo "-- used and emptied, beside REPLACE"
sql "INSERT INTO r1 VALUES (2, 1000)"
sql "ALTER TABLE r1 DROP PARTITION 2"
replace_beside 2 "ALTER TABLE r2 REPLACE PARTITION 2 FROM source"
echo "-- with rows, beside REPLACE"
sql "INSERT INTO r1 VALUES (3, 1000)"
replace_beside 3 "ALTER TABLE r2 REPLACE PARTITION 3 FROM source"

sql "DROP TABLE source SYNC"
