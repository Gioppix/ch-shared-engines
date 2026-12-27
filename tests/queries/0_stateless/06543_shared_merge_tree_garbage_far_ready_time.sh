#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The longest lifetime that counts is 100 years. This is later than the last `DateTime`.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

garbage="FROM system.shared_merge_tree_garbage WHERE database = currentDatabase() AND table = 't'"
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_dropped_parts_lifetime = 3153600000"
sql "INSERT INTO t VALUES (1)"
sql "ALTER TABLE t DROP PARTITION ID 'all'"
for _ in {1..600}; do
    [[ $(sql "SELECT count() $garbage AND state = 'waits for age'") == 1 ]] && break
    sleep 0.1
done
sql "SELECT name, state, ready_time - remove_time, ready_time > toDateTime64('2110-01-01 00:00:00', 0) $garbage"
