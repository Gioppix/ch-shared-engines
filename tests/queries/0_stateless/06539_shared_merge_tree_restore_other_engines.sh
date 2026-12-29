#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RESTORE of the backup of a `MergeTree` or `ReplicatedMergeTree` table into a `SharedMergeTree` table.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function backup()
{
    echo "S3(s3_conn, 'backups/$CLICKHOUSE_DATABASE/${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

packed="min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_bytes_for_wide_part = 1000000000"
full="min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0"
columns="k UInt64, s String, INDEX i s TYPE bloom_filter, PROJECTION p (SELECT s, count() GROUP BY s)"

function create_shared()
{
    sql "CREATE TABLE $1 UUID '$(sql "SELECT generateUUIDv4()")' ($columns) ENGINE = SharedMergeTree ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

# Makes a backup of `source` and restores it into a new table `shared`.
function convert()
{
    sql "BACKUP TABLE source TO $(backup "$1")" | grep -oE "BACKUP_CREATED|\([A-Z_]+\)$" | tail -1
    create_shared "shared_$1"
    sql "RESTORE TABLE source AS shared_$1 FROM $(backup "$1") SETTINGS allow_different_table_def = 1" |
        grep -oE "RESTORED|would miss them: [^.]*|\([A-Z_]+\)$" | head -1
    sql "SELECT count(), sum(k) FROM shared_$1"
}

replicated="ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/source', '1')"
for storage in packed full; do
    for engine in MergeTree "$replicated"; do
        name="$storage${engine%%MergeTree*}"
        echo "-- $name"
        sql "CREATE TABLE source ($columns) ENGINE = $engine ORDER BY k SETTINGS ${!storage}"
        sql "SYSTEM STOP MERGES source"
        sql "INSERT INTO source VALUES (1, 'a'), (2, 'b')"
        sql "INSERT INTO source VALUES (3, 'b')"
        convert "$name"
        sql "SELECT s, count() FROM shared_$name GROUP BY s ORDER BY s"
        # The files of the index and of the projection were left out.
        sql "SELECT count(), countIf(secondary_indices_compressed_bytes > 0), countIf(has(projections, 'p')) FROM system.parts
            WHERE database = currentDatabase() AND table = 'shared_$name' AND active"
        sql "DROP TABLE source SYNC"
    done
done

sql "CREATE TABLE source ($columns) ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, lightweight_mutation_projection_mode = 'rebuild', $packed"
sql "INSERT INTO source VALUES (1, 'a'), (2, 'b')"

echo "-- rows that a lightweight DELETE has hidden stay hidden"
sql "DELETE FROM source WHERE k = 1 SETTINGS lightweight_deletes_sync = 2, lightweight_delete_mode = 'alter_update'"
convert deleted

echo "-- mutations that are not finished: the first one changes no values"
sql "SYSTEM STOP MERGES source"
sql "ALTER TABLE source MATERIALIZE INDEX i SETTINGS mutations_sync = 0"
convert index
sql "ALTER TABLE source DELETE WHERE k = 2 SETTINGS mutations_sync = 0"
sql "ALTER TABLE source UPDATE s = 'x' WHERE k = 1 SETTINGS mutations_sync = 0"
convert delete
sql "DROP TABLE source SYNC"

echo "-- ReplicatedMergeTree also stores the mutations that are finished"
sql "CREATE TABLE source ($columns) ENGINE = ${replicated/source/finished} ORDER BY k SETTINGS $packed"
sql "INSERT INTO source VALUES (1, 'a'), (2, 'b')"
sql "ALTER TABLE source UPDATE s = concat(s, 'x') WHERE k = 1 SETTINGS mutations_sync = 2"
sql "INSERT INTO source VALUES (3, 'c')"
convert finished
sql "SELECT k, s FROM shared_finished ORDER BY k"
sql "SYSTEM STOP MERGES source"
sql "ALTER TABLE source UPDATE s = concat(s, 'y') WHERE 1 SETTINGS mutations_sync = 0"
convert unfinished
sql "DROP TABLE source SYNC"
# The other tables stay, so that the audit finds the record of each object.
