#!/usr/bin/env bash
# Tags: long, zookeeper, no-fasttest
# long: a round waits for the position of the replica
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The last entry of the log in a quiet table is old. It can only go when the next one comes, so the cleaner has to wait from then on, and must
# not ask Keeper at once.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for_one_entry()
{
    local end=$((SECONDS + 300))
    until [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log'") == 1 ]]; do
        ((SECONDS < end)) || { echo "timeout"; break; }
        sleep 0.5
    done
}

# An entry that can go waits for 10 seconds.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
        cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
sql "INSERT INTO t VALUES (1)"
wait_for_one_entry
sleep 15

sql "INSERT INTO t VALUES (2)"
created=$(sql "SELECT toUnixTimestamp(max(ctime)) FROM system.zookeeper WHERE path = '$path/log'")
wait_for_one_entry
sql "SYSTEM FLUSH LOGS zookeeper_log"
# Each look at Keeper reads the node `retired`.
sql "SELECT 'looks in the first 8 seconds: ' || countIf(event_time < toDateTime($created) + 8), 'looks: ' || (count() > 0) FROM system.zookeeper_log
    WHERE event_time >= toDateTime($created) AND type = 'Request' AND op_num = 'Exists' AND path = '$path/retired' FORMAT TSV"
sql "SELECT arraySort(groupArray(k)) FROM t"
