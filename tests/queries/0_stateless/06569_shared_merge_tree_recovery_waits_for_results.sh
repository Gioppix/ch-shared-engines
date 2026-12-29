#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement that has waited for its mutation or merge has told the client that the rows are gone. If Keeper was lost before the object
# storage has the result, a mutation would run again in the recovered table, and queries would see the rows until then. A merge with
# `DEDUPLICATE` would not even run again.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

# In the background, nothing is written to the object storage during the test.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64, a UInt64, b UInt64) ENGINE = SharedMergeTree('$root/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000,
        cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000001"

function get_last_result()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper
        WHERE path = '$root/t/log' AND match(value, '(^|\n)type: (merge|mutate)\n')"
}

function check()
{
    local before last position
    before=$(get_last_result)
    $CLICKHOUSE_CLIENT --mutations_sync 0 --optimize_throw_if_noop 1 -q "$1"
    last=$(get_last_result)
    position=$($CLICKHOUSE_CLIENT -q "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root/t' AND name = 'recovery'")
    echo "$1: $((last > before)) $((position >= last))"
}

$CLICKHOUSE_CLIENT -q "INSERT INTO t SELECT number, 0, 0 FROM numbers(10)"
check "ALTER TABLE t DELETE WHERE k = 1 SETTINGS mutations_sync = 1"
check "ALTER TABLE t UPDATE a = 1 WHERE k = 2 SETTINGS mutations_sync = 2"
check "DELETE FROM t WHERE k = 3"
check "ALTER TABLE t DROP COLUMN b"
$CLICKHOUSE_CLIENT --async_insert 0 -q "INSERT INTO t SELECT number, 0 FROM numbers(10) SETTINGS deduplicate_insert = 'disable'"
check "OPTIMIZE TABLE t FINAL DEDUPLICATE"
$CLICKHOUSE_CLIENT -q "SELECT k, a FROM t ORDER BY k, a; DROP TABLE t"
