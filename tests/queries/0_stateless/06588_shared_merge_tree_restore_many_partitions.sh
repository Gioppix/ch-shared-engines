#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The nodes of a recovered table do not fit into one transaction, but the two of a partition are created together, as in every table.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY k ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000"
sql "INSERT INTO t SELECT number FROM numbers(101) SETTINGS max_partitions_per_insert_block = 101"
# It returns when the object storage has everything before it.
sql "ALTER TABLE t DROP PARTITION 100"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SELECT count(), sum(k) FROM t"

sql "SELECT count(), countIf(numbers.czxid = jobs.czxid), uniqExact(numbers.czxid) > 1
    FROM (SELECT name, czxid FROM system.zookeeper WHERE path = '$path/block_numbers') AS numbers
    JOIN (SELECT name, czxid FROM system.zookeeper WHERE path = '$path/jobs') AS jobs USING (name)"
