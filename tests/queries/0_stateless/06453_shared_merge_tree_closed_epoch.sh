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
        SYSTEM DISABLE FAILPOINT smt_session_pause;
        SYSTEM DISABLE FAILPOINT smt_updater_pause;
    "
}
trap disable_failpoints EXIT

# Nobody has to keep the data of a replica whose epoch was closed. So it must not answer any query as soon as it can know that,
# even if the watch on its epoch arrives late. Here the watch is held back.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 -q "$1" 2>&1
}

function expect()
{
    local error=$1 output
    output=$(sql "$2")
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

function close_epoch()
{
    local epoch record
    epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '$1'")
    record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/closed_epochs' LIMIT 1")
    $CLICKHOUSE_KEEPER_CLIENT -q "create '$path/closed_epochs/$epoch' '$record'; rmr '$path/epochs/$epoch'"
}

function wait_for_join()
{
    for _ in {1..300}; do
        [[ $(sql "SELECT count() FROM r1") == 1 ]] && break
        sleep 0.1
    done
    sql "SELECT count() FROM r1"
}

for replica in 1 2; do
    # Each part is one object, and the table has no recovery, because the merge gate compares the number of objects.
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
done
sql "INSERT INTO r1 VALUES (1)"
# Closes an epoch in the ordinary way, and `close_epoch` copies its record.
sql "DETACH TABLE r1"
sql "ATTACH TABLE r1"
sql "SELECT count() FROM r1"

echo "-- a statement that looks at the log finds it out, and then no other query is answered either"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
close_epoch 1
expect TABLE_IS_READ_ONLY "SYSTEM SYNC REPLICA r1"
expect TABLE_IS_READ_ONLY "SELECT count() FROM r1"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"

echo "-- the replica joins again by itself"
wait_for_join

echo "-- the same after an insert that was refused for this reason, also if nobody reads the log"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
close_epoch 1
expect TABLE_IS_READ_ONLY "INSERT INTO r1 VALUES (2)"
expect TABLE_IS_READ_ONLY "SELECT count() FROM r1"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_join
sql "SELECT count() FROM r2"
