#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Which parts `OPTIMIZE` can merge, and when it returns.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

function disable_failpoints()
{
    for name in smt_apply_log_pause_before_entry smt_open_part_fail; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function expect()
{
    local error=$1
    shift
    local output
    output=$("$@" 2>&1)
    grep -o -m1 "($error)" <<< "$output" || echo "expected $error, got: $output"
}

# New rows in three parts of a new partition, so that no part of an earlier case takes part.
function insert()
{
    sql "INSERT INTO r1 SELECT $1, 1; INSERT INTO r1 SELECT $1, 2; INSERT INTO r1 SELECT $1, 3; SYSTEM SYNC REPLICA r2"
}

function start_merge()
{
    # shellcheck disable=SC2086
    timeout 120 $CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-$1" -q "OPTIMIZE TABLE r1 PARTITION $1 SETTINGS optimize_throw_if_noop = 1" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge" 2>&1 &
}

function parts()
{
    sql "SELECT arraySort(groupUniqArray(_part)), count() FROM r1 WHERE p = $1"
}

for i in 1 2; do
    # With recovery, `OPTIMIZE` also waits until the object storage has the merge, so killing it in this time is an error.
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/t', '$i') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

echo "-- the block numbers of a partition do not start at 0, as after a recovery"
sql "INSERT INTO r1 VALUES (2, 1)"
value=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/block_numbers' AND name = '2'")
# In one transaction, like the first insert into a partition.
sql "INSERT INTO system.zookeeper (path, name, value) VALUES ('$path/t/block_numbers', '1', '${value/base: 0/base: 100}'), ('$path/t/jobs', '1', '')"
for i in 1 2 3; do sql "INSERT INTO r1 VALUES (1, $i)"; done
parts 1
echo "-- an insert that is still open above the parts does not matter"
keeper "create '$path/t/block_numbers/1/block-' 'open' PERSISTENT SEQUENTIAL"
open_block=$(sql "SELECT name FROM system.zookeeper WHERE path = '$path/t/block_numbers/1'")
echo "$open_block"
sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
parts 1
echo "-- but no merge goes over it"
sql "INSERT INTO r1 VALUES (1, 4)"
expect CANNOT_ASSIGN_OPTIMIZE sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
parts 1
keeper "rm '$path/t/block_numbers/1/${open_block:?}'"
sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
parts 1

echo "-- merges are stopped by a statement"
insert 4
sql "SYSTEM STOP MERGES r1"
expect ABORTED sql "OPTIMIZE TABLE r1 PARTITION 4 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM START MERGES r1"
sql "OPTIMIZE TABLE r1 PARTITION 4 SETTINGS optimize_throw_if_noop = 1"
parts 4

echo "-- the query returns only after this server has applied the merge"
insert 5
insert 7
sql "SYSTEM SYNC REPLICA r1"
# So that only r1 can reach the failpoint.
sql "DETACH TABLE r2"
sql "SYSTEM ENABLE FAILPOINT smt_apply_log_pause_before_entry"
start_merge 7
sql "SYSTEM WAIT FAILPOINT smt_apply_log_pause_before_entry PAUSE"
for _ in {1..10}; do
    [[ $(sql "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-7'") == 1 ]] || { echo "returned too early"; break; }
done
sql "SYSTEM DISABLE FAILPOINT smt_apply_log_pause_before_entry"
wait
cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge"
sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND partition = '7' AND active"

echo "-- the query is killed while it waits for that, but the merge is committed, so this is no error"
sql "SYSTEM ENABLE FAILPOINT smt_apply_log_pause_before_entry"
start_merge 5
sql "SYSTEM WAIT FAILPOINT smt_apply_log_pause_before_entry PAUSE"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-5' ASYNC FORMAT Null"
wait
cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-merge"
sql "SYSTEM DISABLE FAILPOINT smt_apply_log_pause_before_entry"
parts 5
sql "ATTACH TABLE r2"

echo "-- a part that cannot be read matters only for the merges of its partition"
insert 8
# Opens the parts of r2.
sql "SELECT count() FROM r2 WHERE p = 8"
sql "SYSTEM ENABLE FAILPOINT smt_open_part_fail"
sql "INSERT INTO r1 VALUES (9, 1)"
sql "SYSTEM SYNC REPLICA r2"
sql "OPTIMIZE TABLE r2 PARTITION 8 SETTINGS optimize_throw_if_noop = 1"
sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND partition = '8' AND active"
expect FAULT_INJECTED sql "OPTIMIZE TABLE r2 PARTITION 9 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
parts 8

echo "-- small parts, and a merge that is too large for a packed part"
sql "CREATE TABLE small_limit (k UInt64) ENGINE = SharedMergeTree('$path/small_limit', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage_on_object_storage = 100000"
for i in 1 2; do sql "INSERT INTO small_limit VALUES ($i)"; done
sql "OPTIMIZE TABLE small_limit SETTINGS optimize_throw_if_noop = 1"
sql "INSERT INTO small_limit VALUES (3)"
sql "INSERT INTO small_limit SELECT number FROM numbers(100000)"
sql "OPTIMIZE TABLE small_limit PARTITION tuple() SETTINGS optimize_throw_if_noop = 1"
sql "SELECT count(), uniqExact(_part) FROM small_limit"
