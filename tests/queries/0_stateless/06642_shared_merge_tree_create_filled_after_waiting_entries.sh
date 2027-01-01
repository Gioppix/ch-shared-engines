#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: it creates its own database with this engine

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A server can receive a statement for a `Replicated` database before it has executed all earlier entries of the log. Then it does not know the
# destination of a new `Buffer` yet, and does not see that several servers would fill the same `SharedMergeTree` table. So it has to look again
# when it executes the entry.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
replicated="${CLICKHOUSE_DATABASE}_replicated"
shared="ORDER BY k SETTINGS storage_policy = 's3_cache'"
buffer="1, 100, 100, 100000, 100000, 100000000, 100000000"
rows="SELECT number AS k FROM numbers(10)"
failpoint="database_replicated_pause_before_initial_query_execution"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none -q "$1" 2>&1
}

trap 'sql "SYSTEM DISABLE FAILPOINT $failpoint"' EXIT

function count_entries()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/replicated/log'"
}

# Runs the statement $2 while the one before it, $1, is in the log and not executed yet.
function run_behind()
{
    local entries
    sql "SYSTEM ENABLE FAILPOINT $failpoint"
    sql "$1" &
    sql "SYSTEM WAIT FAILPOINT $failpoint PAUSE"
    entries=$(count_entries)
    sql "$2" | grep -oE "into the same SharedMergeTree table|EMPTY AS SELECT|SUPPORT_IS_DISABLED" &
    for _ in {1..600}; do
        [[ $(count_entries) -gt $entries ]] && break
        sleep 0.1
    done
    echo "entries behind: $(($(count_entries) - entries))"
    sql "SYSTEM DISABLE FAILPOINT $failpoint"
    wait
}

sql "CREATE DATABASE $replicated ENGINE = Replicated('$path/replicated', 's1', 'r1')"

echo "-- the destination is a SharedMergeTree"
run_behind "CREATE TABLE $replicated.target (k UInt64) ENGINE = SharedMergeTree $shared" \
    "CREATE TABLE $replicated.buffer ENGINE = Buffer('', target, $buffer) AS $rows"
sql "SELECT name FROM system.tables WHERE database = '$replicated' ORDER BY name"
sql "SELECT count() FROM $replicated.target"

echo "-- the destination is another table"
run_behind "CREATE TABLE $replicated.plain (k UInt64) ENGINE = MergeTree ORDER BY k" \
    "CREATE TABLE $replicated.buffer ENGINE = Buffer('', plain, $buffer) AS $rows"
sql "SELECT count() FROM $replicated.buffer"

echo "-- the way that the message names"
sql "CREATE TABLE $replicated.empty ENGINE = Buffer('', target, $buffer) EMPTY AS $rows"
sql "SELECT count() FROM $replicated.empty"
sql "DROP DATABASE $replicated SYNC"

sql "CREATE TABLE own (k UInt64) ENGINE = SharedMergeTree('$path/own', '1') $shared"
sql "INSERT INTO own $rows"
sql "SELECT count() FROM own"
