#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The server warns about each injected fault that is blocked.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_insert_memory_limit_after_commit;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
    "
}
trap disable_failpoints EXIT

# As soon as the request for the commit is sent, only its outcome decides what the client is told. If a committed insert ended
# with an ordinary error, the client would repeat it, and the rows would be there twice.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, prewarm_mark_cache = 1"

# After the commit, the insert exceeds a memory limit.
sql "SYSTEM ENABLE FAILPOINT smt_insert_memory_limit_after_commit"

echo "-- the insert is committed"
sql "INSERT INTO t VALUES (1)"
sql "SELECT k FROM t ORDER BY k"

echo "-- the reply of Keeper is lost, and Keeper cannot be asked"
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "INSERT INTO t VALUES (2)" | grep -o "(UNKNOWN_STATUS_OF_INSERT)\|(MEMORY_LIMIT_EXCEEDED)" | head -n 1
sql "SYSTEM SYNC REPLICA t"
sql "SELECT k FROM t ORDER BY k"
