#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
        SYSTEM DISABLE FAILPOINT smt_lose_part_object;
        SYSTEM DISABLE FAILPOINT smt_open_part_fail;
        SYSTEM DISABLE FAILPOINT smt_write_part_object_twice;
    "
}
trap disable_failpoints EXIT

# What happens to an insert that does not wait if Keeper or the object storage fails. The audit after the test finds each object
# that is left over and each one that is missing.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --insert_keeper_max_retries 0 -q "$1" 2>&1
}

function expect()
{
    local error=$1 output
    output=$(sql "$2")
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
for replica in 1 2; do
    # Each part is one object, and the table has no recovery, because the merge gate compares the number of objects.
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') PARTITION BY k % 2 ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
done
sql "INSERT INTO r1 VALUES (1)"

echo "-- the commit is lost before Keeper gets it. The session is alive, so Keeper can tell, and nothing stays"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
expect KEEPER_EXCEPTION "INSERT INTO r1 VALUES (3)"
sql "SELECT k FROM r1 ORDER BY k"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/block_numbers/1'"

echo "-- only the reply is lost: the insert is successful"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "INSERT INTO r1 VALUES (5)"
sql "SELECT k FROM r1 ORDER BY k"
sql "SELECT k FROM r2 ORDER BY k SETTINGS select_sequential_consistency = 1"

echo "-- Keeper cannot be asked: the client learns that the outcome is unknown. The rows are there completely or not at all"
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
expect UNKNOWN_STATUS_OF_INSERT "INSERT INTO r1 VALUES (15)"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
expect UNKNOWN_STATUS_OF_INSERT "INSERT INTO r1 VALUES (17)"
sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM SYNC REPLICA r1"
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT k FROM r1 ORDER BY k"
sql "SELECT k FROM r2 ORDER BY k"

echo "-- the next insert works, also after a new join"
sql "INSERT INTO r1 VALUES (7)"
# As long as an outcome is unknown, the replica holds back its position. After that the object of the part that was not inserted is
# gone, and nobody could delete it after a new join.
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'")
end=$((SECONDS + 120))
while ((SECONDS < end)); do
    [[ $(sql "SELECT extract(value, 'applied: ([0-9-]*)') = (SELECT toString(toUInt64(max(substring(name, 5)))) FROM system.zookeeper WHERE path = '$path/log')
        FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'") == 1 ]] && break
    sleep 0.1
done
sql "DETACH TABLE r1"
sql "ATTACH TABLE r1"
sql "INSERT INTO r1 VALUES (9)"
sql "SELECT k FROM r1 ORDER BY k"

echo "-- an insert that fails before the commit leaves nothing behind"
expect FUNCTION_THROW_IF_VALUE_IS_NON_ZERO "INSERT INTO r1 SELECT number + throwIf(number = 50) FROM numbers(100) SETTINGS max_block_size = 10, min_insert_block_size_rows = 60, max_insert_threads = 1"
expect TOO_MANY_PARTS "INSERT INTO r1 SELECT number FROM numbers(10) SETTINGS max_partitions_per_insert_block = 1"
sql "SELECT count() FROM r1"

echo "-- a file that is written twice: both objects belong to the part"
sql "SYSTEM ENABLE FAILPOINT smt_write_part_object_twice"
sql "INSERT INTO r1 VALUES (10)"
sql "SELECT count() FROM r1 WHERE k = 10"
echo "-- an object that was not written: the part is refused and leaves nothing behind"
sql "SYSTEM ENABLE FAILPOINT smt_lose_part_object"
expect CORRUPTED_DATA "INSERT INTO r1 VALUES (12)"
sql "SELECT count() FROM r1 WHERE k = 12"

echo "-- a part that cannot be opened: queries fail and name it, inserts and the position go on"
sql "SYSTEM ENABLE FAILPOINT smt_open_part_fail"
sql "INSERT INTO r1 VALUES (11)"
sql "SYSTEM SYNC REPLICA r2"
expect FAULT_INJECTED "SELECT count() FROM r2 WHERE NOT ignore(k)"
sql "SELECT k FROM r2" | grep -o -m1 "Cannot open the part 1_[0-9]*_[0-9]*_0"
sql "SELECT table, queue_size, log_pointer = max(log_pointer) OVER () FROM system.replicas WHERE database = currentDatabase() ORDER BY table"
sql "SELECT count() FROM r1 WHERE k = 11"
sql "INSERT INTO r2 VALUES (13)"
sql "SELECT total_rows FROM system.tables WHERE database = currentDatabase() ORDER BY name"
echo "-- it works as soon as the part can be read"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
sql "SELECT count(), max(k) FROM r2"
sql "SELECT count() FROM r1 SETTINGS select_sequential_consistency = 1"

echo "-- an insert that Keeper refuses, here because of the version of the schema, leaves nothing behind"
metadata=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path' AND name = 'metadata'")
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/metadata' '$metadata'"
expect KEEPER_EXCEPTION "INSERT INTO r1 VALUES (14)"
sql "SELECT count() FROM r1 SETTINGS select_sequential_consistency = 1"
