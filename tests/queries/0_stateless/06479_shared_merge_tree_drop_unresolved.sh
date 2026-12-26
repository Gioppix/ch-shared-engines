#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The table warns that the outcome of a commit stays unknown.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
    "
}
trap disable_failpoints EXIT

# A table is dropped while the outcome of a commit is unknown. Then a background thread destroys the commit, which still has a request
# to send to Keeper.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --insert_keeper_max_retries 0 --async_insert 0 -q "$1" 2>&1
}

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "INSERT INTO t VALUES (1)" | grep -o "(UNKNOWN_STATUS_OF_INSERT)"
sql "DROP TABLE t SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX' AND name = 't'"
