#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A RESTORE that ends before its commit leaves nothing, and can be repeated. The audit after the test finds objects that were not deleted.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
log="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1 < /dev/null
}

function clean_up()
{
    sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_block_numbers; SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_restore_pause_before_definition" > /dev/null
}
trap clean_up EXIT

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') PARTITION BY $2 ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

function restore()
{
    sql "RESTORE TABLE $1 AS $2 FROM $(backup "$1") SETTINGS allow_different_table_def = 1$3" | grep -oE "RESTORED|\([A-Z_]+\)$"
}

function show()
{
    sql "SELECT '$1', count(), sum(k), uniqExact(_part) FROM $1 SETTINGS enable_filesystem_cache = 0"
}

create source "k % 2"
sql "INSERT INTO source SELECT number FROM numbers(10)"
sql "BACKUP TABLE source TO $(backup source)" | cut -f 2

echo "-- the table is altered before the commit"
create altered "k % 2"
sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit"
restore source altered > "$log" &
sql "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE"
sql "ALTER TABLE altered ADD COLUMN v UInt64 DEFAULT 5"
sql "SYSTEM NOTIFY FAILPOINT smt_replace_partition_pause_before_commit"
wait
cat "$log"
show altered
restore source altered
show altered

echo "-- the table is altered after the comparison of the definitions"
sql "CREATE TABLE indexed UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64, INDEX i k TYPE minmax) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO indexed VALUES (1), (2)"
sql "BACKUP TABLE indexed TO $(backup indexed)" | cut -f 2
sql "SYSTEM ENABLE FAILPOINT smt_restore_pause_before_definition"
sql "RESTORE TABLE indexed AS dropped FROM $(backup indexed)" | grep -oE "RESTORED|\([A-Z_]+\)$" > "$log" &
sql "SYSTEM WAIT FAILPOINT smt_restore_pause_before_definition PAUSE"
sql "ALTER TABLE dropped DROP INDEX i"
sql "SYSTEM NOTIFY FAILPOINT smt_restore_pause_before_definition"
wait
cat "$log"
show dropped
sql "RESTORE TABLE indexed AS not_dropped FROM $(backup indexed)" | cut -f 2
sql "SELECT count(), sum(secondary_indices_compressed_bytes) > 0 FROM system.parts WHERE database = currentDatabase() AND table = 'not_dropped' AND active"

echo "-- the query is killed before the commit"
create killed "k % 2"
sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_block_numbers"
restore source killed > "$log" &
sql "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_block_numbers PAUSE"
sql "KILL QUERY WHERE current_database = currentDatabase() AND query LIKE 'RESTORE TABLE source AS killed %' ASYNC FORMAT Null"
sql "SYSTEM NOTIFY FAILPOINT smt_replace_partition_pause_before_block_numbers"
wait
cat "$log"
show killed
restore source killed
show killed

# The table was empty at the beginning of the RESTORE, and somebody else adds rows before its commit.
function restore_with()
{
    for i in 1 2; do
        sql "CREATE TABLE $1$i (k UInt64) ENGINE = SharedMergeTree('$path/$1', '$i') PARTITION BY k % 2 ORDER BY k
            SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    done
    sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit"
    restore source "$1"1 "$3" > "$log" &
    sql "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE"
    $2
    sql "SYSTEM NOTIFY FAILPOINT smt_replace_partition_pause_before_commit"
    wait
    cat "$log"
    show "$1"1
}
echo "-- another replica restores the same backup"
restore_with twice "restore source twice2"
echo "-- another replica inserts"
function insert() { sql "INSERT INTO $1 VALUES (100)"; }
restore_with inserted "insert inserted2"
echo "-- the same, and it is allowed"
restore_with allowed "insert allowed2" ", allow_non_empty_tables = 1"

echo "-- more parts than one commit can add"
sql "CREATE TABLE many (k UInt64) ENGINE = MergeTree PARTITION BY k ORDER BY k"
sql "INSERT INTO many SELECT number FROM numbers(1001) SETTINGS max_partitions_per_insert_block = 0, max_insert_block_size = 2000, max_insert_threads = 1"
sql "BACKUP TABLE many TO $(backup many)" | cut -f 2
create many_restored k
restore many many_restored
show many_restored
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/many_restored/log' AND value LIKE '%type: replace\n%'"
rm "$log"
# Tables with rows stay, so that the audit finds the record of each object.
