#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A backup has the definition of a view and the data of its inner table, but not the definition of the inner table.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 2 --alter_sync 2 -q "$1" 2>&1 < /dev/null
}

function restore()
{
    sql "RESTORE $1 FROM $backup $2" | grep -oE "RESTORED|was not compared|already contains some data|\([A-Z_]+\)$" | paste -sd ' '
}

function show()
{
    sql "SELECT '$1', count(), sum(s) FROM $1"
}

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
sql "CREATE TABLE source (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE MATERIALIZED VIEW v ENGINE = SharedSummingMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache' AS SELECT k % 3 AS k, sum(k) AS s FROM source GROUP BY k"
inner=$(sql "SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%'")
# Nothing in the backup shows this index.
sql "ALTER TABLE \`$inner\` ADD INDEX i s TYPE minmax"
sql "INSERT INTO source SELECT number FROM numbers(10)"
sql "INSERT INTO source SELECT number FROM numbers(10)"
sql "BACKUP TABLE v TO $backup" | cut -f 2

echo "-- a new view, whose table has no files of the index"
restore "TABLE v AS w"
show w
sql "OPTIMIZE TABLE w FINAL"
show w
sql "SELECT sum(secondary_indices_compressed_bytes) FROM system.parts WHERE database = currentDatabase() AND active AND table IN
    (SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%' AND name != '$inner')"

echo "-- into a view that exists"
restore "TABLE v AS w"
restore "TABLE v AS w" "SETTINGS allow_non_empty_tables = 1"
show w
restore "TABLE v AS w" "SETTINGS allow_non_empty_tables = 1, allow_different_table_def = 1"
show w
show v
# The tables stay, so that the audit finds the record of each object.
