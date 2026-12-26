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

# A replica is dropped while the outcome of its commit is unknown. Then a background thread destroys the commit, which still has a
# request to send to Keeper. The other replica keeps the table, so that no object is left over.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --insert_keeper_max_retries 0 --async_insert 0 -q "$1" 2>&1
}

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
for replica in 1 2; do
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "INSERT INTO r1 VALUES (1)" | grep -o "(UNKNOWN_STATUS_OF_INSERT)"
sql "DROP TABLE r1 SYNC"
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT k FROM r2"
