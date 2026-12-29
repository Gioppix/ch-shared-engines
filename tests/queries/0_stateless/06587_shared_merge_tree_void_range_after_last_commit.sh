#!/usr/bin/env bash
# Tags: long, zookeeper, no-fasttest
# long: a round waits for the position of the replica
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An insert replaces the token of a dropped part, so the void range can go. No other commit follows, and no entry of the log can go. The cleaner
# has to run all the same.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_deduplicate 1 --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + $2))
    until [[ $(sql "$1") == 1 ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.2
    done
}

ranges="SELECT arrayStringConcat(extractAll(value, 'void: ([0-9]+\\t[0-9]+)'), ', ') FROM system.zookeeper
    WHERE path = '$path/block_numbers' AND name = 'all' FORMAT TSVRaw"

# A round is worth it after 30 seconds. Without a reason, there is one after 6 minutes.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
        old_parts_lifetime = 3600, cleanup_delay_period = 3, cleanup_delay_period_random_add = 0"
for k in 1 2 3; do sql "INSERT INTO t VALUES ($k)"; done
sql "ALTER TABLE t DROP PART 'all_2_2_0'"

echo "-- a round has removed all entries that can go. The range stays, because its token is still there"
wait_for "SELECT count() = 1 FROM system.zookeeper WHERE path = '$path/log'" 300
wait_for "SELECT (SELECT max(mzxid) FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning')
    > (SELECT max(czxid) FROM system.zookeeper WHERE path = '$path/log')" 60
sql "$ranges"

echo "-- the row is inserted again, and the range goes"
sql "INSERT INTO t VALUES (3)"
wait_for "SELECT value NOT LIKE '%void%' FROM system.zookeeper WHERE path = '$path/block_numbers' AND name = 'all'" 120
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log'"
sql "SELECT k, count() FROM t GROUP BY k ORDER BY k"
