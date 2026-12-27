#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RESTORE adds the parts of all partitions in one commit, and ends without knowing its outcome. It must not add the rows twice.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function cleanup()
{
    sql "SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_before_op; SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome" > /dev/null
}
trap cleanup EXIT

function count_unresolved()
{
    sql "SELECT sum(unresolved_attempts) FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'r1'"
}

function show()
{
    for i in 1 2; do
        sql "SELECT 'replica $i', count(), sum(k), uniqExact(_part), uniqExact(_partition_id) FROM r$i SETTINGS enable_filesystem_cache = 0"
    done
}

function restore()
{
    $CLICKHOUSE_CLIENT --keeper_max_retries "$1" -q "RESTORE TABLE t AS r1 FROM $backup SETTINGS allow_different_table_def = 1, allow_non_empty_tables = ${2:-0}" 2>&1 |
        grep -oE "RESTORED|[0-9]+ of them are there, and nobody knows yet whether the next [0-9]+ are|it can have succeeded nevertheless|The statement can be repeated|Do not repeat the RESTORE|The table can have other rows|\([A-Z_]+\)$"
}

# The outcome stays unknown as long as the failpoint is enabled.
function lose()
{
    sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_$1_op"
    restore 0 "${2:-0}"
    echo "$(count_unresolved) unknown"
    sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
    for _ in {1..600}; do
        [[ $(count_unresolved) == 0 ]] && break
        sleep 0.1
    done
    echo "$(count_unresolved) unknown"
    show
}

backup="S3(s3_conn, 'backups/$CLICKHOUSE_DATABASE/$CLICKHOUSE_TEST_UNIQUE_NAME')"
settings="PARTITION BY k % 3 ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
    min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0"
sql "CREATE TABLE t UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64) ENGINE = SharedMergeTree $settings"
for i in 1 2 3; do sql "INSERT INTO t SELECT 10 * $i + number FROM numbers(10)"; done
sql "BACKUP TABLE t TO $backup" | grep -o "BACKUP_CREATED"
for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/r', '$i') $settings"
done

echo "-- the request is lost"
lose before
echo "-- the reply is lost"
lose after
echo "-- repeated"
restore 10
show
echo "-- after a TRUNCATE"
sql "TRUNCATE TABLE r1"
restore 10
show
echo "-- the reply is lost, and the RESTORE goes on: its own parts are no reason to refuse it"
sql "TRUNCATE TABLE r1"
sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_after_op"
restore 10
show
echo "-- the request is lost, and the RESTORE sends its parts again"
sql "TRUNCATE TABLE r1"
sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_before_op"
restore 10
show
echo "-- a lost reply when the table already had rows"
lose after 1
