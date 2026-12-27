#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_task_pause"' EXIT

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 30"
}

create t

# The name of the replica is taken, so the table is destroyed directly after it has looked at the recovery log. This look must not start
# the task that writes the log. It would use members of the table that are gone. If it does start, it stops at the failpoint, and the
# statement waits for it without an end.
sql "SYSTEM ENABLE FAILPOINT smt_recovery_task_pause"
for _ in {1..10}; do
    create refused | grep -o -m1 REPLICA_ALREADY_EXISTS
done | uniq -c | sed 's/^ *//'
sql "SYSTEM DISABLE FAILPOINT smt_recovery_task_pause"

sql "INSERT INTO t VALUES (1)"
sql "SELECT k FROM t"
