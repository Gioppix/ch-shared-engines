#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# To select a merge, a replica looks at the parts, reads the open blocks, and looks at the parts again. It cannot merge a part that has come
# in between. `OPTIMIZE ... FINAL` has to begin again then, because such a part is not a reason to leave the partition as it is.
# The tables are not dropped at the end: the merge gate checks them after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --optimize_throw_if_noop 1 --optimize_skip_merged_partitions 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_merge_predicate_pause_before_log"' EXIT

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

# Runs the statement $2 between the two looks of `OPTIMIZE` in the partition $1.
function run_between()
{
    sql "INSERT INTO r1 SELECT $1, number FROM numbers(10)"
    sql "INSERT INTO r1 SELECT $1, number FROM numbers(10, 10)"
    sql "SYSTEM SYNC REPLICA r2"
    sql "SYSTEM ENABLE FAILPOINT smt_merge_predicate_pause_before_log"
    sql "OPTIMIZE TABLE r2 PARTITION $1 FINAL" &
    sql "SYSTEM WAIT FAILPOINT smt_merge_predicate_pause_before_log PAUSE"
    sql "$2"
    sql "SYSTEM DISABLE FAILPOINT smt_merge_predicate_pause_before_log"
    wait
    # `system.parts` has the part of another replica only when it is open. A query that reads the data waits for that.
    sql "SELECT * FROM r2 SETTINGS select_sequential_consistency = 1 FORMAT Null"
    sql "SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition = '$1' ORDER BY name"
}

echo "-- an insert"
run_between 1 "INSERT INTO r1 SELECT 1, number FROM numbers(20, 10)"
echo "-- a merge of the other replica"
run_between 2 "OPTIMIZE TABLE r1 PARTITION 2 FINAL"
