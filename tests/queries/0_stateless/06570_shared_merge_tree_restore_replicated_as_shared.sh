#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With restore_replicated_merge_tree_to_shared_merge_tree, RESTORE creates a SharedMergeTree table for a ReplicatedMergeTree one.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1 < /dev/null
}

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

function show()
{
    sql "SELECT engine FROM system.tables WHERE database = currentDatabase() AND (name = '$1' OR name LIKE '.inner%') ORDER BY name"
    sql "SELECT ${2:-count()}, sum(s) FROM $1"
}

function restore()
{
    sql "RESTORE TABLE $1 FROM $(backup "$1") SETTINGS restore_replicated_merge_tree_to_shared_merge_tree = 1$2" | grep -oE "RESTORED|already contains some data|\([A-Z_]+\)$" | paste -sd ' '
}

echo "-- a table"
sql "CREATE TABLE t (k UInt64, s UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', '1') PARTITION BY k % 2 ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO t SELECT number, number FROM numbers(10)"
sql "BACKUP TABLE t TO $(backup t)" | cut -f 2
sql "DROP TABLE t SYNC"
restore t
show t
sql "INSERT INTO t VALUES (10, 10)"
sql "OPTIMIZE TABLE t FINAL"
sql "DETACH TABLE t; ATTACH TABLE t"
show t

echo "-- into the table that exists"
restore t
restore t ", allow_non_empty_tables = 1"
show t

echo "-- a view with its table"
sql "CREATE TABLE source (n UInt64) ENGINE = MergeTree ORDER BY n"
sql "CREATE MATERIALIZED VIEW v ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/v', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'
    AS SELECT n % 3 AS k, sum(n) AS s FROM source GROUP BY k"
sql "INSERT INTO source SELECT number FROM numbers(10)"
sql "BACKUP TABLE v TO $(backup v)" | cut -f 2
sql "DROP TABLE v SYNC"
restore v
show v "uniqExact(k)"
sql "INSERT INTO source SELECT number FROM numbers(10)"
show v "uniqExact(k)"
