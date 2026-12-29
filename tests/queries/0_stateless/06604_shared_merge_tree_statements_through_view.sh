#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A materialized view hands commands for partitions to its inner table. All replicas of a `Replicated` database share this table, so only one of them
# may execute such a statement. Otherwise `ATTACH PARTITION ... FROM` adds the rows once for each replica.

database="${CLICKHOUSE_DATABASE}_replicated"
settings="storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, index_granularity = 8192, index_granularity_bytes = 10485760"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --distributed_ddl_output_mode throw -q "$1" 2>&1
}

function show()
{
    sql "SYSTEM SYNC DATABASE REPLICA ${database}_2"
    sql "SELECT p, count(), sum(k) FROM $database.v GROUP BY p ORDER BY p SETTINGS select_sequential_consistency = 1"
}

for replica in "" _2; do
    sql "CREATE DATABASE $database$replica ENGINE = Replicated('/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db', 's1', 'r$replica')"
done
sql "CREATE TABLE data (p UInt8, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/data', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
sql "INSERT INTO data SELECT number % 2, number FROM numbers(10)"
sql "CREATE TABLE $database.source (p UInt8, k UInt64) ENGINE = Null" > /dev/null
sql "CREATE MATERIALIZED VIEW $database.v ENGINE = SharedMergeTree PARTITION BY p ORDER BY k SETTINGS $settings AS SELECT p, k FROM $database.source" > /dev/null

echo "-- rows are added once"
sql "ALTER TABLE $database.v ATTACH PARTITION 0 FROM $CLICKHOUSE_DATABASE.data, ATTACH PARTITION 1 FROM $CLICKHOUSE_DATABASE.data" > /dev/null
show

echo "-- several commands, each is applied once"
sql "ALTER TABLE $database.v ATTACH PARTITION 0 FROM $CLICKHOUSE_DATABASE.data, DETACH PARTITION 1" > /dev/null
show
sql "ALTER TABLE $database.v ATTACH PARTITION 1" > /dev/null
show

echo "-- a replica executes MOVE PARTITION late, the rows that were inserted meanwhile stay"
sql "DETACH DATABASE ${database}_2"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode none -q "ALTER TABLE $database.v MOVE PARTITION 0 TO TABLE $CLICKHOUSE_DATABASE.data"
sql "INSERT INTO $database.source VALUES (0, 1000)"
sql "ATTACH DATABASE ${database}_2"
show
path=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$database'")
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: move out%'"

echo "-- a command that changes the view itself reaches all replicas"
sql "ALTER TABLE $database.v MODIFY COMMENT 'new'" > /dev/null
sql "SYSTEM SYNC DATABASE REPLICA ${database}_2"
sql "SELECT count() FROM system.tables WHERE database IN ('$database', '${database}_2') AND name = 'v' AND comment = 'new'"

for replica in _2 ""; do
    sql "DROP DATABASE $database$replica SYNC"
done
