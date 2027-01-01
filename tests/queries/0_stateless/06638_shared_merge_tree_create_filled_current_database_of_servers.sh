#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: `ON CLUSTER` is not allowed there, and it creates its own database with this engine

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The refusal to fill a `SharedMergeTree` table from several servers has to find the same destination of a `Buffer` as the servers do, also if
# the statement does not name its database. Each case has a statement that is refused and one that only fills tables of other engines.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
replicated="${CLICKHOUSE_DATABASE}_replicated"
other="${CLICKHOUSE_DATABASE}_other"
memory="${CLICKHOUSE_DATABASE}_memory"
# These two also exist in the database `default`.
first="first_$CLICKHOUSE_DATABASE"
second="second_$CLICKHOUSE_DATABASE"
cluster="ON CLUSTER test_shard_localhost"
shared="ORDER BY k SETTINGS storage_policy = 's3_cache'"
buffer="1, 100, 100, 100000, 100000, 100000000, 100000000"
rows="SELECT number AS k FROM numbers(10)"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none --allow_experimental_time_series_table 1 -q "$1" 2>&1
}

function refused()
{
    local output
    output=$(sql "$1")
    if [[ $output == *"into the same SharedMergeTree table"*"(SUPPORT_IS_DISABLED)"* ]]; then
        echo "refused"
    else
        echo "not refused: $output"
    fi
}

echo "-- Replicated database, the statement has the setting database"
sql "CREATE DATABASE $replicated ENGINE = Replicated('$path/replicated', 's1', 'r1')"
sql "CREATE DATABASE $other"
sql "CREATE TABLE $other.target (k UInt64) ENGINE = SharedMergeTree('$path/target', '1') $shared"
sql "CREATE TABLE $replicated.target (k UInt64) ENGINE = MergeTree ORDER BY k"
refused "CREATE TABLE $replicated.empty_name ENGINE = Buffer('', target, $buffer) AS $rows SETTINGS database = '$other'"
refused "CREATE TABLE $replicated.current_name ENGINE = Buffer(currentDatabase(), target, $buffer) AS $rows SETTINGS database = '$other'"
sql "CREATE TABLE $other.plain (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE TABLE $replicated.plain (k UInt64) ENGINE = SharedMergeTree $shared"
sql "CREATE TABLE $replicated.empty_name ENGINE = Buffer('', plain, $buffer) AS $rows SETTINGS database = '$other'"
sql "OPTIMIZE TABLE $replicated.empty_name"
sql "SELECT (SELECT count() FROM $other.plain), (SELECT count() FROM $replicated.plain)"
sql "DROP DATABASE $replicated SYNC"
sql "DROP DATABASE $other SYNC"

echo "-- ON CLUSTER, an empty name is the default database of the servers, currentDatabase is the one of the session"
sql "CREATE TABLE $first (k UInt64) ENGINE = SharedMergeTree('$path/first', '1') $shared"
sql "CREATE TABLE default.$first (k UInt64) ENGINE = MergeTree ORDER BY k"
refused "CREATE TABLE current_name $cluster ENGINE = Buffer(currentDatabase(), $first, $buffer) AS $rows"
sql "CREATE TABLE empty_name $cluster ENGINE = Buffer('', $first, $buffer) AS $rows"
sql "OPTIMIZE TABLE empty_name"
sql "SELECT (SELECT count() FROM $first), (SELECT count() FROM default.$first)"
sql "CREATE TABLE $second (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE TABLE default.$second (k UInt64) ENGINE = SharedMergeTree('$path/second', '1') $shared"
refused "CREATE TABLE empty_name_2 $cluster ENGINE = Buffer('', $second, $buffer) AS $rows"
sql "CREATE TABLE current_name_2 $cluster ENGINE = Buffer(currentDatabase(), $second, $buffer) AS $rows"
sql "OPTIMIZE TABLE current_name_2"
sql "SELECT (SELECT count() FROM $second), (SELECT count() FROM default.$second)"
sql "DROP TABLE empty_name SYNC"
sql "DROP TABLE default.$first SYNC"
sql "DROP TABLE default.$second SYNC"

echo "-- a view that is left from an inner table of a dropped TimeSeries table, in a database without UUIDs"
series="ENGINE = TimeSeries SETTINGS version = 9, store_time_ranges = 0, recent_samples_ttl_seconds = 0
    SAMPLES INNER ENGINE = Memory TAGS INNER ENGINE = Memory METRIC FAMILIES INNER ENGINE = Memory"
samples="SELECT 'm' AS metric_name, map('env', 'prod') AS tags, [(toDateTime64(100 + number, 3), toFloat64(number))] AS samples,
    '' AS metric_family, '' AS type, '' AS unit, '' AS help FROM numbers(10)"
sql "CREATE DATABASE $memory ENGINE = Memory"
sql "CREATE TABLE $memory.series $series"
sql "CREATE MATERIALIZED VIEW waits TO $first AS SELECT toUInt64(value) AS k FROM $memory.\`.inner.samples.series\`"
sql "DROP TABLE $memory.series"
refused "CREATE TABLE $memory.series $cluster $series AS $samples"
echo "-- the new table has no inner table for recent samples"
sql "DROP TABLE waits SYNC"
sql "CREATE TABLE $memory.\`.inner.recentsamples.series\` (value Float64) ENGINE = Memory"
sql "CREATE MATERIALIZED VIEW waits TO $first AS SELECT toUInt64(value) AS k FROM $memory.\`.inner.recentsamples.series\`"
sql "DROP TABLE $memory.\`.inner.recentsamples.series\`"
sql "CREATE TABLE $memory.series $cluster $series AS $samples"
sql "SELECT (SELECT count() FROM $memory.\`.inner.samples.series\`), (SELECT count() FROM $first)"
echo "-- the inner table of a view is a TimeSeries table"
sql "DROP TABLE waits SYNC"
sql "CREATE TABLE $memory.source ENGINE = Memory AS SELECT number FROM numbers(10)"
samples="${samples/numbers(10)/$memory.source}"
sql "CREATE MATERIALIZED VIEW $memory.view ENGINE = TimeSeries AS $samples"
sql "CREATE MATERIALIZED VIEW waits TO $first AS SELECT toUInt64(1) AS k FROM $memory.\`.inner.samples..inner.view\`"
sql "DROP TABLE $memory.view"
refused "CREATE MATERIALIZED VIEW $memory.view $cluster ENGINE = TimeSeries POPULATE AS $samples"
sql "DROP TABLE waits SYNC"
refused "CREATE MATERIALIZED VIEW $memory.view $cluster ENGINE = TimeSeries POPULATE AS $samples SETTINGS default_table_engine = 'SharedMergeTree'"
sql "CREATE MATERIALIZED VIEW $memory.view $cluster ENGINE = TimeSeries POPULATE AS $samples"
sql "SELECT (SELECT count() > 0 FROM $memory.\`.inner.samples..inner.view\`), (SELECT count() FROM $first)"
sql "DROP DATABASE $memory"

sql "INSERT INTO $first $rows"
sql "SELECT count() FROM $first"
