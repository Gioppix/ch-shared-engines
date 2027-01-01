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
        SYSTEM DISABLE FAILPOINT smt_updater_pause;
    "
}
trap disable_failpoints EXIT

# An insert is successful as soon as Keeper has it, even if its own replica has not read the log that far. Then a query has to
# wait for it, and must not return without the new rows. Here nobody reads the log until the failpoint is switched off.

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

for replica in 1 2; do
    # Each part is one object, and the table has no recovery, because the merge gate compares the number of objects.
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
done

sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "INSERT INTO r1 VALUES (1)"
echo "-- the replica of the insert waits for it, the other one only if it is asked to"
expect TIMEOUT_EXCEEDED "SELECT count() FROM r1 SETTINGS max_execution_time = 1"
sql "SELECT count() FROM r2"
expect TIMEOUT_EXCEEDED "SELECT count() FROM r2 SETTINGS max_execution_time = 1, select_sequential_consistency = 1"
expect TIMEOUT_EXCEEDED "SET max_execution_time = 1; SYSTEM SYNC REPLICA r2"

echo "-- all of them go on as soon as the log is read"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
sql "SELECT count() FROM r1"
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT count() FROM r2"
