#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One commit adds up to 1,000 parts. If a RESTORE ends between two commits, it says how many parts are there.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
backup="Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME')"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1 < /dev/null
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_block_numbers; SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit" > /dev/null' EXIT

function restore()
{
    sql "RESTORE TABLE source AS t FROM $backup SETTINGS allow_different_table_def = 1" |
        grep -oE "RESTORED|[0-9]+ of them are there|run TRUNCATE TABLE before the RESTORE is repeated|\([A-Z_]+\)$"
}

function show()
{
    sql "SELECT count(), uniqExact(_part) FROM t SETTINGS enable_filesystem_cache = 0"
    # The commits so far.
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: replace\n%'"
}

sql "CREATE TABLE source (k UInt64) ENGINE = MergeTree PARTITION BY k ORDER BY k"
sql "INSERT INTO source SELECT number FROM numbers(1001) SETTINGS max_partitions_per_insert_block = 0, max_insert_block_size = 2000, max_insert_threads = 1"
sql "BACKUP TABLE source TO $backup" | cut -f 2
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY k ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
# Otherwise the entries can be gone before they are counted.
sql "SYSTEM STOP CLEANUP t"

echo "-- the query is killed between the two commits"
sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit"
restore > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log" &
sql "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE"
# The first commit has its block numbers already, so only the second one stops there.
sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_block_numbers"
sql "SYSTEM NOTIFY FAILPOINT smt_replace_partition_pause_before_commit"
sql "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_block_numbers PAUSE"
sql "KILL QUERY WHERE current_database = currentDatabase() AND query LIKE 'RESTORE TABLE source AS t %' ASYNC FORMAT Null"
sql "SYSTEM NOTIFY FAILPOINT smt_replace_partition_pause_before_block_numbers"
wait
cat "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
show

echo "-- it is repeated"
sql "TRUNCATE TABLE t"
restore
show
sql "SYSTEM START CLEANUP t"
# The table stays, so that the audit finds the record of each object.
