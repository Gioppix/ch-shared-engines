#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_create_table_pause_before_recovery_check"' EXIT

# While CREATE looks at a table with recovery, another server drops it. Then CREATE makes a new table.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE r$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1"
}

# Without rows, because the audit after the test does not wait until the objects of a dropped table are deleted.
create 1

sql "SYSTEM ENABLE FAILPOINT smt_create_table_pause_before_recovery_check"
create 2 &
sql "SYSTEM WAIT FAILPOINT smt_create_table_pause_before_recovery_check PAUSE"
sql "DROP TABLE r1 SYNC"
sql "SYSTEM NOTIFY FAILPOINT smt_create_table_pause_before_recovery_check"
wait

sql "INSERT INTO r2 VALUES (2)"
sql "SELECT k FROM r2"
sql "SELECT is_readonly, total_replicas FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'"
