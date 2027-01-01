#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_create_table_pause_before_recovery_starts"' EXIT

# CREATE of a table with recovery sends its requests to the object storage one after the other, so each of them makes it slower.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 "${@:2}" -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE $1_$2 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '$2') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = ${3:-30}" "${@:4}"
}

echo "-- requests of a CREATE, if it is not the first one of the server"
create first 1
id="$CLICKHOUSE_TEST_UNIQUE_NAME-$RANDOM$RANDOM"
create next 1 30 --query_id "$id"
sql "SYSTEM FLUSH LOGS query_log"
sql "SELECT arrayJoin(['S3PutObject', 'S3GetObject', 'S3HeadObject', 'S3ListObjects', 'S3DeleteObjects']) AS event, ProfileEvents[event]
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '$id' AND type = 'QueryFinish'"

echo "-- three replicas are created at once: each statement looks for the first state, which another one is about to write"
for i in {1..8}; do
    for replica in 1 2 3; do
        create "at_once_$i" "$replica" &
    done
    wait
done
sql "SELECT count(), sum(is_readonly), min(total_replicas) FROM system.replicas WHERE database = currentDatabase() AND table LIKE 'at\\_once\\_%'"

echo "-- another replica is faster with the first state, and has rows already"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_pause_before_recovery_starts"
create t 1 1 &
sql "SYSTEM WAIT FAILPOINT smt_create_table_pause_before_recovery_starts PAUSE"
create t 2 1
sql "INSERT INTO t_2 VALUES (1)"
sql "SYSTEM NOTIFY FAILPOINT smt_create_table_pause_before_recovery_starts"
wait
sql "INSERT INTO t_1 VALUES (2)"
for replica in 1 2; do
    sql "SYSTEM SYNC REPLICA t_$replica"
    sql "SELECT k FROM t_$replica ORDER BY k"
done
sql "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase() AND table = 't_1'"
sql "SELECT extract(value, 'state: ([a-z]+)') FROM system.zookeeper WHERE path = '$path/t' AND name = 'recovery'"
