#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: a failpoint
# long: waits for more than the timeout of a session

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"' EXIT

# A replica that never comes back holds back the cleaning only until another one closes its epoch. If it does come back, it joins again.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..1200}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function open_epochs()
{
    sql "SELECT count(), countIf(name = '$epoch') FROM system.zookeeper WHERE path = '$path/epochs'"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
            shared_merge_tree_inactive_replica_cutoff_seconds = 1, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '2'")
[[ $epoch =~ ^[0-9a-f]{32}$ ]] || exit 1

echo "-- the process of the second replica is gone, and its session has ended"
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE r2"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/epochs/$epoch/active'"
sql "INSERT INTO r1 VALUES (1)"
sql "INSERT INTO r1 VALUES (2)"
sql "OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1"
merge=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
open_epochs

echo "-- its epoch is closed, and then the inputs of the merge can go"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/closed_epochs' AND name = '$epoch'"
open_epochs
wait_for "SELECT count() = 1 AND min(name) > '$merge' FROM system.zookeeper WHERE path = '$path/log'"
sql "SELECT name FROM system.zookeeper WHERE path = '$path/members' ORDER BY name"

echo "-- it comes back with another epoch"
sql "ATTACH TABLE r2"
sql "INSERT INTO r2 VALUES (3)"
open_epochs
for i in 1 2; do
    sql "SELECT k FROM r$i ORDER BY k SETTINGS select_sequential_consistency = 1"
done

# The tables stay, so that the audit finds the record of each object.
