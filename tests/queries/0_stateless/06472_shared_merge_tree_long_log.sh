#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoint

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_log_limit_for_small_files_is_three"' EXIT

# The entries of a long log stay in Keeper for a long time, so new ones have no small files. This holds for inserts and for merges. With
# the failpoint, a log with more than 3 entries is long.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1"
}

function insert()
{
    # An insert uses the length that its replica has seen last.
    sql "SYSTEM SYNC REPLICA r1"
    sql "INSERT INTO r1 VALUES ($1)"
}

# Settings that change the files of a part are fixed, because the test runner randomizes them.
for replica in 1 2; do
    # The cleaner must not remove entries of the log that the test looks at. With recovery, there would be more of them.
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            min_bytes_for_wide_part = '1T', min_rows_for_wide_part = 0, max_bytes_to_buffer_for_packed_part = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

sql "SYSTEM ENABLE FAILPOINT smt_log_limit_for_small_files_is_three"
for k in {1..5}; do insert "$k"; done
sql "SYSTEM DISABLE FAILPOINT smt_log_limit_for_small_files_is_three"
insert 6
sql "SYSTEM SYNC REPLICA r1"
sql "SYSTEM ENABLE FAILPOINT smt_log_limit_for_small_files_is_three"
sql "OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1"

# The first entry creates the table, and the last one is the merge.
sql "SELECT toUInt32(substring(name, 5)) AS entry, value LIKE '%\nsmall files: %' FROM system.zookeeper WHERE path = '$path/log' ORDER BY entry"
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT count(), sum(k) FROM r2"
sql "SYSTEM FLUSH LOGS query_log"
sql "SELECT sum(ProfileEvents['SharedMergeTreeSmallFilesLeftOutOfLongLog']) FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Insert'"
