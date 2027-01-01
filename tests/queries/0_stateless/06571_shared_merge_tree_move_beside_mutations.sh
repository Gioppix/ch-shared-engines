#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each new mutation changes a version that the commit of a `MOVE PARTITION` checks, also a mutation of another partition. So a `MOVE` looks at the
# mutations directly before its commit. Otherwise it never ends beside many mutations.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 0 --alter_sync 0 -q "$1" 2>&1
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_move_partition_pause_before_last_look; SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit"' EXIT

for table in source destination; do
    sql "CREATE TABLE $table (p UInt8, k UInt64, v UInt64) ENGINE = SharedMergeTree('$path/$table', '1') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0"
done
# The mutations wait.
sql "INSERT INTO source SELECT 1 + number % 5, number, 1 FROM numbers(50); SYSTEM STOP MERGES source"

function show_error() { grep -oE '\([A-Z_]{8,}\)|These partitions were .*: [0-9, ]+'; }

# The statement $2 stops at the failpoint $1 while a mutation of the partition $3 is accepted.
function with_mutation()
{
    sql "SYSTEM ENABLE FAILPOINT $1"
    sql "$2" | show_error &
    sql "SYSTEM WAIT FAILPOINT $1 PAUSE"
    sql "ALTER TABLE source UPDATE v = 2 IN PARTITION $3 WHERE 1"
    sql "SYSTEM DISABLE FAILPOINT $1"
    wait
    sql "SELECT _table, arraySort(groupUniqArray(p)) FROM merge(currentDatabase(), '^(source|destination)$') GROUP BY _table ORDER BY _table"
}

echo "-- a mutation of another partition: one commit is enough"
with_mutation smt_move_partition_pause_before_last_look "ALTER TABLE source MOVE PARTITION 2 TO TABLE destination" 1
sql "SYSTEM FLUSH LOGS zookeeper_log"
sql "SELECT count() FROM system.zookeeper_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND type = 'Request' AND op_num = 'Create'
    AND startsWith(path, '$path/destination/block_numbers/2/block-')"

echo "-- a mutation of the partition itself"
with_mutation smt_move_partition_pause_before_last_look "ALTER TABLE source MOVE PARTITION 3 TO TABLE destination" 3

echo "-- a mutation of a later partition stops DETACH PARTITION ALL in the middle"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'source' FORMAT Null"
with_mutation smt_drop_partition_pause_before_commit "ALTER TABLE source DETACH PARTITION ALL" 4

echo "-- TRUNCATE is stopped after the partition 1, which was empty before, so it names none"
sql "SYSTEM ENABLE FAILPOINT smt_drop_partition_pause_before_commit"
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-truncate" -q "TRUNCATE TABLE source" 2>&1 | show_error &
sql "SYSTEM WAIT FAILPOINT smt_drop_partition_pause_before_commit PAUSE"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-truncate' FORMAT Null"
sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit"
wait
sql "SELECT arraySort(groupUniqArray(p)) FROM source"
