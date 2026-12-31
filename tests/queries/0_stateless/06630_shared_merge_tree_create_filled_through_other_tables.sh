#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: `ON CLUSTER` is not allowed there, and it creates its own database with this engine

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If several servers execute a statement that fills something, they also double the rows if these reach a `SharedMergeTree` table through another one.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
replicated="${CLICKHOUSE_DATABASE}_replicated"
memory="${CLICKHOUSE_DATABASE}_memory"
cluster="ON CLUSTER test_shard_localhost"
settings="SETTINGS storage_policy = 's3_cache'"
buffer="1, 100, 100, 100000, 100000, 100000000, 100000000"
rows="SELECT number AS k FROM numbers(10)"
series="SELECT 'm' AS metric_name, map('env', 'prod') AS tags, [(toDateTime64(100 + number, 3), toFloat64(number))] AS samples,
    '' AS metric_family, '' AS type, '' AS unit, '' AS help FROM numbers(10)"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none --allow_experimental_time_series_table 1 -q "$1" 2>&1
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
sql "CREATE TABLE target (k UInt64) ENGINE = SharedMergeTree('$path/target', '1') ORDER BY k $settings"

echo "-- a Buffer in front of it: a new one, the inner table of a view, one that exists, and one behind another one"
sql "CREATE TABLE near ENGINE = Buffer(currentDatabase(), target, $buffer)"
sql "CREATE TABLE far ENGINE = Buffer(currentDatabase(), near, $buffer)"
refused "CREATE TABLE new_target $cluster ENGINE = Buffer($CLICKHOUSE_DATABASE, target, $buffer) AS $rows"
refused "CREATE MATERIALIZED VIEW view_buffer $cluster (k UInt64) ENGINE = Buffer($CLICKHOUSE_DATABASE, target, $buffer) POPULATE AS SELECT k FROM source"
refused "CREATE TABLE new_near $cluster ENGINE = Buffer('$CLICKHOUSE_DATABASE', 'near', $buffer) AS $rows"
refused "CREATE MATERIALIZED VIEW view_far $cluster TO far POPULATE AS SELECT k FROM source"

echo "-- a table of each server, and a view of it"
sql "CREATE TABLE of_server (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE MATERIALIZED VIEW of_server_view TO target AS SELECT k FROM of_server"
refused "CREATE MATERIALIZED VIEW view_of_server $cluster TO of_server POPULATE AS SELECT k FROM source"

echo "-- the targets of a TimeSeries table"
sql "CREATE TABLE ts_samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = SharedMergeTree('$path/samples', '1') ORDER BY (id, timestamp) $settings"
sql "CREATE TABLE ts_tags (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String)) ENGINE = Memory"
sql "CREATE TABLE ts_families (metric_family String, type LowCardinality(String), unit LowCardinality(String), help String) ENGINE = Memory"
targets="ENGINE = TimeSeries SETTINGS version = 9, store_time_ranges = 0, recent_samples_ttl_seconds = 0
    SAMPLES $CLICKHOUSE_DATABASE.ts_samples TAGS $CLICKHOUSE_DATABASE.ts_tags METRIC FAMILIES $CLICKHOUSE_DATABASE.ts_families"
refused "CREATE TABLE new_series $cluster $targets AS $series"

echo "-- a view to a TimeSeries table with inner tables"
sql "CREATE TABLE inner_tables ENGINE = TimeSeries SETTINGS version = 10, recent_samples_ttl_seconds = 0
    SAMPLES INNER ENGINE = SharedMergeTree('$path/inner/samples', '1') $settings
    TAGS INNER ENGINE = SharedReplacingMergeTree('$path/inner/tags', '1') $settings
    TIME RANGES INNER ENGINE = SharedAggregatingMergeTree('$path/inner/time_ranges', '1') $settings
    METRIC FAMILIES INNER ENGINE = SharedReplacingMergeTree('$path/inner/metric_families', '1') $settings"
refused "CREATE MATERIALIZED VIEW view_inner $cluster TO inner_tables POPULATE AS SELECT 'm' AS metric_name, [(toDateTime64(k, 3), toFloat64(k))] AS samples FROM source"

echo "-- Replicated database"
sql "CREATE DATABASE $replicated ENGINE = Replicated('$path/replicated', 's1', 'r1')"
refused "CREATE TABLE $replicated.new_series $targets AS $series"
refused "CREATE TABLE $replicated.new_buffer ENGINE = Buffer($CLICKHOUSE_DATABASE, target, $buffer) AS $rows"

echo "-- a view that is left from a dropped table with the name of the new one"
sql "CREATE DATABASE $memory ENGINE = Memory"
sql "CREATE TABLE $memory.new_again (k UInt64) ENGINE = Memory"
sql "CREATE MATERIALIZED VIEW waits_for_table TO target AS SELECT k FROM $memory.new_again"
sql "DROP TABLE $memory.new_again"
refused "CREATE TABLE $memory.new_again $cluster ENGINE = Memory AS $rows"

echo "-- nothing was created or filled"
sql "SELECT count() FROM system.tables WHERE database IN ('$CLICKHOUSE_DATABASE', '$replicated', '$memory') AND match(name, '^(new|view)_')"
sql "SELECT (SELECT count() FROM target), (SELECT count() FROM of_server), (SELECT count() FROM ts_samples), (SELECT count() FROM timeSeriesSamples(inner_tables))"

echo "-- the way in the message"
sql "CREATE TABLE new_series $cluster $targets EMPTY AS $series"
sql "INSERT INTO new_series $series"
sql "SELECT count(), uniqExact(timestamp) FROM ts_samples"

echo "-- one server, and tables that every server has for itself"
sql "CREATE TABLE direct ENGINE = Buffer(currentDatabase(), target, $buffer) AS $rows"
sql "OPTIMIZE TABLE direct"
sql "SELECT count() FROM target"
sql "CREATE TABLE plain (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE TABLE plain_buffer $cluster ENGINE = Buffer($CLICKHOUSE_DATABASE, plain, $buffer) AS $rows"
sql "OPTIMIZE TABLE plain_buffer"
sql "SELECT count() FROM plain"

echo "-- a view that is left does not get the rows: the table has a temporary name first, or the new one is a view itself"
sql "CREATE TABLE of_view (k UInt64) ENGINE = SharedMergeTree('$path/of_view', '1') ORDER BY k $settings"
sql "CREATE TABLE again (k UInt64) ENGINE = Memory"
sql "CREATE MATERIALIZED VIEW waits_for_again TO of_view AS SELECT k FROM again"
sql "DROP TABLE again SYNC"
sql "CREATE TABLE again $cluster ENGINE = Memory AS $rows"
sql "CREATE MATERIALIZED VIEW $memory.again ENGINE = Memory AS SELECT k FROM source"
sql "CREATE MATERIALIZED VIEW waits_for_view TO of_view AS SELECT k FROM $memory.again"
sql "DROP TABLE $memory.again"
sql "CREATE MATERIALIZED VIEW $memory.again $cluster ENGINE = Memory POPULATE AS SELECT k FROM source"
sql "SELECT (SELECT count() FROM again), (SELECT count() FROM $memory.again), (SELECT count() FROM of_view)"

echo "-- two views that lead back to the first table"
sql "CREATE TABLE ring_1 (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE TABLE ring_2 (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE MATERIALIZED VIEW ring_there TO ring_2 AS SELECT k FROM ring_1"
sql "CREATE MATERIALIZED VIEW ring_back TO ring_1 AS SELECT k FROM ring_2"
sql "CREATE MATERIALIZED VIEW ring_view $cluster TO ring_1 POPULATE AS SELECT k FROM source" | grep -o "(TOO_DEEP_RECURSION)" | head -1

sql "DROP DATABASE $replicated SYNC"
sql "DROP DATABASE $memory"
