#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: `ON CLUSTER` is not allowed there, and it creates its own database with this engine

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If several servers execute `CREATE ... AS SELECT` or `POPULATE`, each of them would insert the rows into the same table.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
replicated="${CLICKHOUSE_DATABASE}_replicated"
lazy="${CLICKHOUSE_DATABASE}_lazy"
cluster="ON CLUSTER test_shard_localhost"
shared="ORDER BY k SETTINGS storage_policy = 's3_cache'"
rows="SELECT number AS k FROM numbers(10)"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none "${@:2}" -q "$1" 2>&1
}

# The statement is refused, and the way that the message names is printed.
function refused()
{
    local output
    output=$(sql "$@")
    if [[ $output == *"(SUPPORT_IS_DISABLED)"* ]]; then
        grep -oE -m1 "EMPTY AS SELECT|without POPULATE|EXCHANGE TABLES" <<< "$output"
    else
        echo "not refused: $output"
    fi
}

sql "CREATE TABLE source (k UInt64) ENGINE = Memory AS $rows"
sql "CREATE TABLE old (k UInt64) ENGINE = SharedMergeTree('$path/old', '1') $shared"
sql "INSERT INTO old VALUES (100)"
sql "CREATE TABLE target (k UInt64) ENGINE = SharedMergeTree('$path/target', '1') $shared"

echo "-- ON CLUSTER"
refused "CREATE TABLE new $cluster ENGINE = SharedMergeTree('$path/new', '1') $shared AS $rows"
refused "CREATE TABLE IF NOT EXISTS new $cluster (k UInt64) ENGINE = SharedReplacingMergeTree('$path/new', '1') $shared AS $rows"
refused "CREATE TABLE new $cluster $shared AS $rows" --default_table_engine SharedMergeTree
refused "CREATE OR REPLACE TABLE old $cluster ENGINE = SharedMergeTree('$path/{uuid}', '1') $shared AS $rows"
refused "REPLACE TABLE old $cluster ENGINE = SharedMergeTree('$path/{uuid}', '1') $shared AS $rows"
refused "CREATE MATERIALIZED VIEW view $cluster ENGINE = SharedMergeTree('$path/view', '1') $shared POPULATE AS SELECT k FROM source"
refused "CREATE MATERIALIZED VIEW view $cluster TO target POPULATE AS SELECT k FROM source"

echo "-- the target is not loaded yet"
sql "CREATE DATABASE $lazy ENGINE = Atomic SETTINGS lazy_load_tables = 1"
sql "CREATE TABLE $lazy.target (k UInt64) ENGINE = SharedMergeTree('$path/lazy', '1') $shared"
sql "DETACH DATABASE $lazy SYNC"
sql "ATTACH DATABASE $lazy"
refused "CREATE MATERIALIZED VIEW view $cluster TO $lazy.target POPULATE AS SELECT k FROM source"
sql "SELECT count() FROM $lazy.target"
sql "DROP DATABASE $lazy SYNC"

echo "-- Replicated database"
sql "CREATE DATABASE $replicated ENGINE = Replicated('$path/replicated', 's1', 'r1')"
refused "CREATE MATERIALIZED VIEW $replicated.view ENGINE = SharedMergeTree $shared POPULATE
    AS SELECT k FROM $CLICKHOUSE_DATABASE.source" --database_replicated_allow_heavy_create 1
refused "CREATE MATERIALIZED VIEW $replicated.view TO $CLICKHOUSE_DATABASE.target POPULATE AS SELECT k FROM $CLICKHOUSE_DATABASE.source"

echo "-- nothing was created or changed"
sql "SELECT name FROM system.tables WHERE database IN ('$CLICKHOUSE_DATABASE', '$replicated') ORDER BY name"
sql "SELECT name FROM system.zookeeper WHERE path = '$path' ORDER BY name"
sql "SELECT k FROM old"
sql "SELECT count() FROM target"

echo "-- the way in the message"
sql "CREATE TABLE new $cluster ENGINE = SharedMergeTree('$path/new', '1') $shared EMPTY AS $rows"
sql "INSERT INTO new $rows"
sql "SELECT count() FROM new"
sql "CREATE MATERIALIZED VIEW view $cluster TO target AS SELECT k FROM source"
sql "INSERT INTO target SELECT k FROM source"
sql "SELECT count() FROM target"

echo "-- one server, and another engine"
sql "CREATE TABLE direct ENGINE = SharedMergeTree('$path/direct', '1') $shared AS $rows"
sql "SELECT count() FROM direct"
sql "CREATE MATERIALIZED VIEW direct_view ENGINE = SharedMergeTree('$path/direct_view', '1') $shared POPULATE AS SELECT k FROM source"
sql "SELECT count() FROM direct_view"
sql "CREATE TABLE other $cluster ENGINE = Memory AS $rows"
sql "SELECT count() FROM other"

sql "DROP DATABASE $replicated SYNC"
