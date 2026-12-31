#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: paths without `{uuid}`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement that fills a `TimeSeries` table must also have created its inner tables. In version 10, the samples are in a table that does not
# merge equal rows, so a repeated statement would add each sample once more. The replica `2` stands for another server.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 --insert_keeper_fault_injection_probability 0 -q "$1" 2>&1
}

function engine()
{
    local settings="SETTINGS storage_policy = 's3_cache'"
    echo "ENGINE = TimeSeries SETTINGS version = 10, recent_samples_ttl_seconds = 0
        SAMPLES INNER ENGINE = SharedMergeTree('$path/$1/samples', '$2') $settings
        TAGS INNER ENGINE = SharedReplacingMergeTree('$path/$1/tags', '$2') $settings
        TIME RANGES INNER ENGINE = SharedAggregatingMergeTree('$path/$1/time_ranges', '$2') $settings
        METRIC FAMILIES INNER ENGINE = SharedReplacingMergeTree('$path/$1/metric_families', '$2') $settings"
}

function rows()
{
    echo "SELECT 'm' AS metric_name, map('env', 'prod') AS tags, [(toDateTime64($1 + number, 3), toFloat64(number))] AS samples,
        '' AS metric_family, '' AS type, '' AS unit, '' AS help FROM numbers(100)"
}

sql "CREATE TABLE first $(engine same 1) AS $(rows 100)"
output=$(sql "CREATE TABLE repeated $(engine same 2) AS $(rows 100)")
[[ $output == *"already exists, so this statement cannot fill it"*"(REPLICA_ALREADY_EXISTS)"* ]] && echo "refused" || echo "not refused: $output"
echo "-- no table is left from the refused statement"
sql "SELECT count(), countIf(name LIKE '.inner_id.%') FROM system.tables WHERE database = currentDatabase()"
sql "SELECT count(), uniqExact(timestamp) FROM timeSeriesSamples(first)"

echo "-- a plain CREATE joins it, and INSERT adds rows"
sql "CREATE TABLE joined $(engine same 2)"
sql "SELECT count(), uniqExact(timestamp) FROM timeSeriesSamples(joined)"
sql "INSERT INTO joined $(rows 200)"
sql "SELECT count(), uniqExact(timestamp) FROM timeSeriesSamples(joined)"

echo "-- another path is free"
sql "CREATE TABLE other $(engine other 1) AS $(rows 100)"
sql "SELECT count(), uniqExact(timestamp) FROM timeSeriesSamples(other)"
