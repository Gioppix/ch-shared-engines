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

# An entry that is missing in the middle of the log is not its end. A replica that took it for the end would report old data as
# the newest.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

# Without deduplication. The entry of the log that is put back by hand is newer than the next one, and the audit compares the tokens
# with the order of the entries.
function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --deduplicate_insert disable -q "$1" 2>&1
}

function expect()
{
    local error=$1 output
    output=$(sql "$2")
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

for replica in 1 2; do
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "INSERT INTO r1 VALUES (1)"
sql "SYSTEM SYNC REPLICA r2"

sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
for k in 2 3 4; do sql "INSERT INTO r1 VALUES ($k)"; done
entry=$(sql "SELECT name FROM system.zookeeper WHERE path = '$path/log' ORDER BY name DESC LIMIT 1 OFFSET 1")
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' AND name = '$entry'")
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/log/$entry'"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"

echo "-- nobody gets an old state instead of the newest one"
expect CORRUPTED_DATA "SYSTEM SYNC REPLICA r2"
expect CORRUPTED_DATA "SELECT count() FROM r2 SETTINGS select_sequential_consistency = 1"
echo "-- the replica of the inserts cannot show them"
expect CORRUPTED_DATA "SELECT count() FROM r1"
echo "-- a replica that has inserted nothing gets the last state if it does not ask for the newest one"
sql "SELECT count() FROM r2"

echo "-- the replicas go on when the entry is back"
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/log/$entry' '$record'"
for replica in 1 2; do
    sql "SYSTEM SYNC REPLICA r$replica"
    sql "SELECT count() FROM r$replica"
done
