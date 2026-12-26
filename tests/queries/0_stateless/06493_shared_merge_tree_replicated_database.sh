#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: creates its own databases with this engine

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Several replicas and rows are in the integration test test_shared_merge_tree. This version does not delete the objects of a dropped
# table, so the tables here have none.

db="${CLICKHOUSE_DATABASE}_replicated"
db2="${CLICKHOUSE_DATABASE}_replicated2"
path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --database_replicated_allow_replicated_engine_arguments 1 -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree${2:-} ORDER BY k SETTINGS storage_policy = 's3_cache'"
}

function expect()
{
    local error=$1 output
    shift
    output=$("$@")
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

sql "CREATE DATABASE $db ENGINE = Replicated('$path/1', 's1', 'r1')"
sql "CREATE DATABASE $db2 ENGINE = Replicated('zookeeper2:$path/2', 's1', 'r1')"

echo "-- the default path and name"
create "$db.t"
uuid=$(sql "SELECT uuid FROM system.tables WHERE database = '$db' AND name = 't'")
# The macros in the config of the server are preferred to the names in the database.
sql "SELECT zookeeper_path = '/clickhouse/tables/$uuid/' || getMacro('shard'), replica_name = getMacro('replica') FROM system.replicas WHERE database = '$db' AND table = 't'"

echo "-- the table has to be in the same Keeper cluster as its database"
# No table is created in the other Keeper, because the audit after the test reads only the first one.
expect BAD_ARGUMENTS create "$db.other" "('zookeeper2:$path/{shard}/other', '{replica}')"
expect BAD_ARGUMENTS create "$db2.other" "('$path/{shard}/other', '{replica}')"
expect BAD_ARGUMENTS create "$db2.other"

echo "-- the refused statements do not stop the databases"
create "$db.next"
sql "SELECT database = '$db' ? 1 : 2, name FROM system.tables WHERE database IN ('$db', '$db2') ORDER BY ALL"

echo "-- nothing stays in Keeper after the last replica, not even the node with the UUID"
uuid=$(sql "SELECT uuid FROM system.tables WHERE database = '$db' AND name = 'next'")
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = '$uuid'"
sql "DROP TABLE $db.next SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = '$uuid'"

sql "DROP DATABASE $db SYNC"
sql "DROP DATABASE $db2 SYNC"
