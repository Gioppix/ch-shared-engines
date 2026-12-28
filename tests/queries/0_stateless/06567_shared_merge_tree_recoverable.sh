#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `system.shared_merge_tree_recoverable` shows what the object storage knows about the tables, without Keeper.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function show()
{
    sql "SELECT replaceOne(path, '$path/', '') AS name, state, generation, position > 0, last_write_time > now() - INTERVAL 1 HOUR, parts, rows, bytes > 0,
            detached_parts, arrayMap(x -> x = (SELECT toString(incarnation) FROM system.shared_merge_tree_recoverable WHERE path = '$path/t'), uses_data_of),
            last_error
        FROM system.shared_merge_tree_recoverable WHERE path IN ('$path/t', '$path/other', '$path/without', '$path/dropped') ORDER BY name"
}

settings="storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "CREATE TABLE t (p UInt8, k UInt64, d Date COMMENT 'a day', INDEX i k TYPE minmax) ENGINE = SharedMergeTree('$path/t', '1') PARTITION BY p ORDER BY k
    SETTINGS $settings, shared_merge_tree_recovery_period_seconds = 1000 COMMENT 'it''s a comment'"
sql "CREATE TABLE other AS t ENGINE = SharedMergeTree('$path/other', '1') PARTITION BY p ORDER BY k
    SETTINGS $settings, shared_merge_tree_recovery_period_seconds = 1000"
sql "CREATE TABLE without (k UInt64) ENGINE = SharedMergeTree('$path/without', '1') ORDER BY k SETTINGS $settings, shared_merge_tree_recovery_period_seconds = 0"
sql "CREATE TABLE dropped (k UInt64) ENGINE = SharedMergeTree('$path/dropped', '1') ORDER BY k SETTINGS $settings, shared_merge_tree_recovery_period_seconds = 1000"
sql "INSERT INTO t SELECT number % 3, number, '2020-01-01' FROM numbers(30)"
sql "DROP TABLE dropped SYNC"
# Every statement but an `INSERT` waits until the object storage has it.
sql "ALTER TABLE t DETACH PARTITION 2"

echo "-- the tables with recovery"
show

echo "-- a table that uses the objects of another one"
sql "ALTER TABLE other ATTACH PARTITION 1 FROM t"
show

echo "-- the statement has the present structure, although the state has the definition from the beginning"
sql "ALTER TABLE t ADD COLUMN s String DEFAULT 'x', MODIFY ORDER BY (k, s), ADD INDEX j s TYPE bloom_filter, DROP INDEX i,
    ADD CONSTRAINT c CHECK k < 1000, ADD PROJECTION q (SELECT p, sum(k) GROUP BY p), MODIFY TTL d + INTERVAL 100 YEAR"
sql "SELECT attach_query FROM system.shared_merge_tree_recoverable WHERE path = '$path/t' FORMAT TSVRaw" > "$CLICKHOUSE_TMP/attach_$CLICKHOUSE_DATABASE.sql"
sql "SHOW CREATE TABLE t FORMAT TSVRaw SETTINGS show_table_uuid_in_table_create_query_if_not_nil = 1" | sed '1s/^CREATE/ATTACH/' > "$CLICKHOUSE_TMP/create_$CLICKHOUSE_DATABASE.sql"
diff "$CLICKHOUSE_TMP/create_$CLICKHOUSE_DATABASE.sql" "$CLICKHOUSE_TMP/attach_$CLICKHOUSE_DATABASE.sql" && echo "the same"
grep -c "PROJECTION q" "$CLICKHOUSE_TMP/attach_$CLICKHOUSE_DATABASE.sql"
rm "$CLICKHOUSE_TMP/create_$CLICKHOUSE_DATABASE.sql" "$CLICKHOUSE_TMP/attach_$CLICKHOUSE_DATABASE.sql"
