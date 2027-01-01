#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The cleaner announces the deletion of the parts of many entries of the log in one write, deletes their objects together, and removes the entries
# in another write. With requests for each entry, a table with many merges would make garbage faster than the cleaner removes it.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 180))
    until [[ $(sql "$1") == 1 ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.5
    done
}

sql "CREATE TABLE t (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
        old_parts_lifetime = 0, shared_merge_tree_dropped_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
sql "SYSTEM STOP CLEANUP t"
sql "INSERT INTO t SELECT number % 50, number FROM numbers(500)"
# Each part of the first partition has a reference, so its first entry leaves a record, which goes together with other ones later.
sql "ALTER TABLE t DETACH PARTITION 0"
sql "ALTER TABLE t ATTACH PARTITION 0"
# One entry for each partition.
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_skip_merged_partitions = 0"
sql "INSERT INTO t VALUES (0, 1000)"
garbage="system.shared_merge_tree_garbage WHERE database = currentDatabase() AND table = 't'"
wait_for "SELECT countIf(state = 'ready') >= 50 AND countIf(state NOT IN ('ready', 'waits for references')) = 0 FROM $garbage"
sql "SELECT 'entries with removed parts: ' || (countIf(value LIKE '%type: merge%') >= 50) FROM system.zookeeper WHERE path = '$path/log'"

sql "SYSTEM START CLEANUP t"
wait_for "SELECT count() = 0 FROM $garbage"
# Each batch writes the list twice. There are three, if each record that had a reference goes after its last user.
sql "SELECT 'the list is empty: ' || (value NOT LIKE '%uid%') || ', few writes: ' || (version BETWEEN 2 AND 10)
    FROM system.zookeeper WHERE path = '$path' AND name = 'cleaning'"
sql "SELECT count(), sum(k) FROM t SETTINGS enable_filesystem_cache = 0"
