#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_create_table_pause_before_request; SYSTEM DISABLE FAILPOINT smt_create_table_lose_reply;
    SYSTEM DISABLE FAILPOINT smt_create_table_pause_before_recovery_check"' EXIT

# CREATE writes all objects of a table with recovery at once, and only then creates the table in Keeper, with the recovery on. If the table exists and the
# statement knows that it has created it, it reads nothing again. In every other case it compares Keeper with the object storage.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 "${@:2}" -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE $1_$2 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '$2') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 30" "${@:3}"
}

function show_recovery()
{
    sql "SELECT extract(value, 'state: ([a-z]+)'), version FROM system.zookeeper WHERE path = '$path/$1' AND name = 'recovery'"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

# The first table of a server sends more requests.
create first 1

echo "-- the recovery is on from the beginning"
create t 1
show_recovery t

echo "-- another statement is faster: this one deletes its objects, and joins the table with the rows of the other replica"
id="$CLICKHOUSE_TEST_UNIQUE_NAME-$RANDOM$RANDOM"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_pause_before_request"
create late 1 --query_id "$id" &
sql "SYSTEM WAIT FAILPOINT smt_create_table_pause_before_request PAUSE"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'late'"
create late 2
sql "INSERT INTO late_2 VALUES (1)"
sql "SYSTEM NOTIFY FAILPOINT smt_create_table_pause_before_request"
wait
sql "INSERT INTO late_1 VALUES (2)"
for replica in 1 2; do
    sql "SYSTEM SYNC REPLICA late_$replica"
    sql "SELECT groupArray(k) FROM (SELECT k FROM late_$replica ORDER BY k)"
done
incarnation=$(get_incarnation late)
sql "SYSTEM FLUSH LOGS blob_storage_log"
sql "SELECT event_type, uniqExact(remote_path), countIf(error != '') FROM system.blob_storage_log
    WHERE event_date >= yesterday() AND query_id = '$id' AND event_type IN ('Upload', 'Delete') AND match(remote_path, 'recovery/[0-9a-f]{32}/') AND position(remote_path, 'recovery/$incarnation/') = 0
    GROUP BY event_type ORDER BY event_type::String"

echo "-- the answer of Keeper is lost: the statement finds its table, and compares it like any other"
id="$CLICKHOUSE_TEST_UNIQUE_NAME-$RANDOM$RANDOM"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_lose_reply"
create lost 1 --query_id "$id"
show_recovery lost
sql "SYSTEM FLUSH LOGS query_log"
sql "SELECT arrayJoin(['S3PutObject', 'S3GetObject', 'S3HeadObject', 'S3ListObjects', 'S3DeleteObjects']) AS event, ProfileEvents[event]
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '$id' AND type = 'QueryFinish'"
sql "INSERT INTO lost_1 VALUES (3)"
sql "SELECT k FROM lost_1"

echo "-- before the join, somebody has marked the table as recovered in another Keeper: the join is refused, and the next look compares and says why"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_pause_before_recovery_check"
create replaced 1 --max_execution_time 60 2>&1 | grep -oE "Cannot create a replica of the table|\([A-Z_]{4,}\)" | sort -u &
sql "SYSTEM WAIT FAILPOINT smt_create_table_pause_before_recovery_check PAUSE"
sql "INSERT INTO system.zookeeper (path, name, value) VALUES ('$path/replaced', 'replaced', '')"
sql "SYSTEM NOTIFY FAILPOINT smt_create_table_pause_before_recovery_check"
wait
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/replaced/replaced'"
create replaced 1
sql "INSERT INTO replaced_1 VALUES (4)"
sql "SELECT k FROM replaced_1"
