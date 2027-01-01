#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: `ON CLUSTER` is not allowed there, and it creates its own database with this engine

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Buffer` can name its destination without a database. The servers of a `Replicated` database then take the table of this database, and not
# the one of the session that has sent the statement. The refusal to fill a `SharedMergeTree` table from several servers has to look at the same.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
replicated="${CLICKHOUSE_DATABASE}_replicated"
memory="${CLICKHOUSE_DATABASE}_memory"
cluster="ON CLUSTER test_shard_localhost"
shared="ORDER BY k SETTINGS storage_policy = 's3_cache'"
buffer="1, 100, 100, 100000, 100000, 100000000, 100000000"
rows="SELECT number AS k FROM numbers(10)"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none -q "$1" 2>&1
}

# The statement is refused, and the way that the message names is printed.
function refused()
{
    local output
    output=$(sql "$1")
    if [[ $output == *"into the same SharedMergeTree table"*"(SUPPORT_IS_DISABLED)"* ]]; then
        grep -oE -m1 "EMPTY AS SELECT|without POPULATE" <<< "$output"
    else
        echo "not refused: $output"
    fi
}

sql "CREATE TABLE source (k UInt64) ENGINE = Memory AS $rows"
sql "CREATE DATABASE $replicated ENGINE = Replicated('$path/replicated', 's1', 'r1')"

echo "-- the table of the Replicated database is a SharedMergeTree, the one of the session is not"
sql "CREATE TABLE target (k UInt64) ENGINE = Memory"
sql "CREATE TABLE $replicated.target (k UInt64) ENGINE = SharedMergeTree $shared"
refused "CREATE TABLE $replicated.empty_name ENGINE = Buffer('', target, $buffer) AS $rows"
refused "CREATE TABLE $replicated.current_name ENGINE = Buffer(currentDatabase(), target, $buffer) AS $rows"

echo "-- the other way round"
sql "CREATE TABLE own (k UInt64) ENGINE = SharedMergeTree('$path/own', '1') $shared"
sql "CREATE TABLE $replicated.own (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE TABLE $replicated.empty_name ENGINE = Buffer('', own, $buffer) AS $rows"
sql "OPTIMIZE TABLE $replicated.empty_name"
sql "SELECT (SELECT count() FROM $replicated.own), (SELECT count() FROM own), (SELECT count() FROM $replicated.target)"
sql "DROP DATABASE $replicated SYNC"

echo "-- a view that is left from the inner table of a dropped view, in a database without UUIDs"
sql "CREATE DATABASE $memory ENGINE = Memory"
sql "CREATE TABLE $memory.plain (k UInt64) ENGINE = Memory"
sql "CREATE MATERIALIZED VIEW $memory.again ENGINE = Memory AS SELECT k FROM source"
sql "CREATE MATERIALIZED VIEW waits TO own AS SELECT k FROM $memory.\`.inner.again\`"
sql "DROP TABLE $memory.again"
refused "CREATE MATERIALIZED VIEW $memory.again $cluster ENGINE = Memory POPULATE AS SELECT k FROM source"
echo "-- it does not get the rows of a view without an inner table"
sql "CREATE MATERIALIZED VIEW $memory.again $cluster TO $memory.plain POPULATE AS SELECT k FROM source"
sql "SELECT (SELECT count() FROM $memory.plain), (SELECT count() FROM own)"
sql "DROP DATABASE $memory"

sql "INSERT INTO own $rows"
sql "SELECT count() FROM own"
