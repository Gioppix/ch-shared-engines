#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RESTORE of a table from its own backup.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function backup()
{
    echo "S3(s3_conn, 'backups/$CLICKHOUSE_DATABASE/${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

# Of BACKUP and RESTORE: the status without the id, or the name of the error.
function status()
{
    grep -oE "BACKUP_CREATED|RESTORED|\([A-Z_]+\)$" | tail -1
}

function message()
{
    grep -oE "$1" | head -1
}

function parts()
{
    sql "SELECT name, rows, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active ORDER BY name"
}

# How many parts have files of the index, and how many have the projection.
function calculated()
{
    sql "SELECT countIf(secondary_indices_compressed_bytes > 0), countIf(has(projections, 'p')) FROM system.parts
        WHERE database = currentDatabase() AND table = '$1' AND active"
}

merges="shared_merge_tree_disable_merges_and_mutations_assignment = 1"
packed="min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_bytes_for_wide_part = 1000000000"
full="min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0"

# With the default path, which has the UUID of the table.
function create()
{
    sql "CREATE TABLE $1 UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64, s String, INDEX i s TYPE bloom_filter, PROJECTION p (SELECT s, count() GROUP BY s))
        ENGINE = SharedMergeTree PARTITION BY k % 2 ORDER BY k SETTINGS storage_policy = 's3_cache', $merges, $2"
}

for storage in packed full; do
    echo "-- $storage: beside the living table"
    create "t_$storage" "${!storage}"
    sql "INSERT INTO t_$storage VALUES (1, 'a')"
    sql "INSERT INTO t_$storage VALUES (3, 'b')"
    sql "OPTIMIZE TABLE t_$storage PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
    sql "INSERT INTO t_$storage VALUES (2, 'c'), (4, 'c')"
    sql "INSERT INTO t_$storage VALUES (5, 'd')"
    parts "t_$storage"
    sql "BACKUP TABLE t_$storage TO $(backup $storage)" | status
    sql "RESTORE TABLE t_$storage AS n_$storage FROM $(backup $storage)" | status
    parts "n_$storage"
    sql "SELECT groupArray((k, s)) FROM (SELECT * FROM n_$storage ORDER BY k)"
    sql "SELECT s, count() FROM n_$storage GROUP BY s ORDER BY s SETTINGS force_optimize_projection = 1"
    sql "SELECT k FROM n_$storage WHERE s = 'b' SETTINGS force_data_skipping_indices = 'i'"
    calculated "n_$storage"

    # The restored parts can be merged with new ones, and the first table does not see them.
    sql "INSERT INTO n_$storage VALUES (7, 'e')"
    sql "OPTIMIZE TABLE n_$storage PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
    sql "SELECT count(), sum(k) FROM n_$storage"
    sql "SELECT count(), sum(k) FROM t_$storage"
done

echo "-- a table with rows"
sql "RESTORE TABLE t_packed AS n_packed FROM $(backup packed)" | status
sql "SELECT count(), sum(k) FROM n_packed"
sql "RESTORE TABLE t_packed AS n_packed FROM $(backup packed) SETTINGS allow_non_empty_tables = 1" | status
sql "SELECT count(), sum(k) FROM n_packed"

echo "-- one partition"
create one "$packed"
sql "RESTORE TABLE t_packed AS one PARTITION '0' FROM $(backup packed)" | status
sql "SELECT count(), sum(k) FROM one"

echo "-- the path is written by hand and has the data of a living table"
path="/clickhouse/tables/$CLICKHOUSE_DATABASE/h"
for i in 1 2; do
    sql "CREATE TABLE h$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k SETTINGS storage_policy = 's3_cache', $merges"
done
sql "INSERT INTO h1 VALUES (1)"
sql "BACKUP TABLE h1 TO $(backup hand)" | status
sql "DROP TABLE h1 SYNC"
for allow in 0 1; do
    sql "RESTORE TABLE h1 FROM $(backup hand) SETTINGS allow_non_empty_tables = $allow" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
    status < "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
    message "there is data at its path" < "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
    rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
    sql "DROP TABLE h1 SYNC"
done
sql "SELECT count(), sum(k) FROM h2"

echo "-- another definition"
function restore_as()
{
    sql "CREATE TABLE $1 UUID '$(sql "SELECT generateUUIDv4()")' ($2) ENGINE = SharedMergeTree PARTITION BY k % 2 ORDER BY $3 SETTINGS storage_policy = 's3_cache', $merges"
    sql "RESTORE TABLE t_packed AS $1 FROM $(backup packed) SETTINGS allow_different_table_def = 1" |
        grep -oE "RESTORED|has the column s, which the table|The column s has the type String|The sorting key of the table|The TTL of the table" | head -1
    sql "SELECT count() FROM $1"
}
restore_as d_missing "k UInt64" k
restore_as d_type "k UInt64, s LowCardinality(String)" k
restore_as d_order "k UInt64, s String" "(k, s)"
restore_as d_ttl "k UInt64, s String" "k TTL toDateTime(k) + INTERVAL 1 DAY"
restore_as d_column_ttl "k UInt64, s String TTL toDateTime(k) + INTERVAL 1 DAY" k
restore_as d_more "k UInt64, s String, n UInt64 DEFAULT k * 10" k
sql "SELECT k, n FROM d_more ORDER BY k"
# The index and the projection have the same names, but other expressions. With the files of the backup the rows would be wrong.
for storage in packed full; do
    sql "CREATE TABLE o_$storage UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64, s String, INDEX i lower(upper(s)) TYPE bloom_filter, PROJECTION p (SELECT s, sum(k) GROUP BY s))
        ENGINE = SharedMergeTree PARTITION BY k % 2 ORDER BY k SETTINGS storage_policy = 's3_cache', $merges, ${!storage}"
    sql "RESTORE TABLE t_$storage AS o_$storage FROM $(backup $storage) SETTINGS allow_different_table_def = 1" | status
    parts "o_$storage"
    calculated "o_$storage"
    sql "SELECT s, sum(k) FROM o_$storage GROUP BY s ORDER BY s"
done

echo "-- a setting that is not supported"
create broken "$packed"
sql "RESTORE TABLE t_packed AS broken FROM $(backup packed) SETTINGS restore_broken_parts_as_detached = 1" | status
sql "SELECT count() FROM broken"
# Tables with rows stay, so that the audit finds the record of each object.
