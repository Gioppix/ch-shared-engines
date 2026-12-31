#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: paths without `{uuid}`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If a `TimeSeries` table cannot be created, the inner tables that were created before the error stay. The query of the user page has to find
# them, and nothing else: whoever drops an inner table of another table loses its rows.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
settings="SETTINGS storage_policy = 's3_cache'"

function sql()
{
    $CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 --insert_keeper_fault_injection_probability 0 \
        --database_atomic_wait_for_drop_and_detach_synchronously 0 -q "$1" 2>&1
}

# The paths of the samples and of the tags, and what fills the table.
function create()
{
    sql "CREATE TABLE $1 ENGINE = TimeSeries SETTINGS version = 10, recent_samples_ttl_seconds = 0
        SAMPLES INNER ENGINE = SharedMergeTree('$path/$2/samples', '1') $settings
        TAGS INNER ENGINE = SharedReplacingMergeTree('$path/$3/tags', '1') $settings
        TIME RANGES INNER ENGINE = SharedAggregatingMergeTree('$path/$2/time_ranges', '1') $settings
        METRIC FAMILIES INNER ENGINE = SharedReplacingMergeTree('$path/$2/metric_families', '1') $settings
        AS SELECT 'm' AS metric_name, map('env', 'prod') AS tags, [(toDateTime64(100 + number, 3), toFloat64(number))] AS samples,
            '' AS metric_family, '' AS type, '' AS unit, '' AS help FROM numbers(100)" | grep -oE -m1 "\(REPLICA_ALREADY_EXISTS\)"
}

function left_alone()
{
    sql "WITH toUUIDOrZero(extract(name, '[0-9a-f-]{36}$')) AS owner
        SELECT $1 FROM system.tables
        WHERE startsWith(name, '.inner_id.')
            AND owner NOT IN (SELECT uuid FROM system.tables)
            AND owner NOT IN (SELECT uuid FROM system.detached_tables)
            AND owner NOT IN (SELECT uuid FROM system.dropped_tables)
            AND database = currentDatabase()"
}

echo "-- tables with inner tables that are needed: in use, detached, dropped a moment ago, and a view"
create in_use in_use in_use
create detached detached detached
create dropped dropped dropped
sql "CREATE TABLE source (k UInt64) ENGINE = Memory"
sql "CREATE MATERIALIZED VIEW view ENGINE = SharedMergeTree('$path/view', '1') ORDER BY k $settings AS SELECT k FROM source"
sql "DETACH TABLE detached"
sql "DROP TABLE dropped"
sql "SELECT countIf(name LIKE '.inner_id.%') FROM system.tables WHERE database = currentDatabase()"
left_alone "count()"

echo "-- the second inner table is refused, so the first one is left"
create new new in_use
left_alone "extract(name, '^[.]inner_id[.][a-z_]+')"
echo "-- it stands in the way of the repeated statement, until it is dropped"
create new new new
sql "DROP TABLE \`$(left_alone name)\` SYNC"
left_alone "count()"
create new new new

echo "-- all rows are there"
sql "ATTACH TABLE detached"
sql "UNDROP TABLE dropped"
for table in in_use detached dropped new; do
    sql "SELECT '$table', count(), uniqExact(timestamp) FROM timeSeriesSamples($table)"
done
