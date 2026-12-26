#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Nobody has to keep the data of a replica whose epoch was closed. So it must not answer any query as soon as it can know that,
# even if the watch on its epoch arrives late. Here the watch is held back.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 -q "$1" 2>&1
}

function expect()
{
    local error=$1 output
    output=$(sql "$2")
    grep -o -m1 "($error)" <<< "$output" || echo "expected $error, got: $output"
}

function close_epoch()
{
    local epoch record
    epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '$1'")
    record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/closed_epochs' LIMIT 1")
    $CLICKHOUSE_KEEPER_CLIENT -q "create '$path/closed_epochs/$epoch' '$record'; rm '$path/epochs/$epoch/active'; rm '$path/epochs/$epoch/position'; rm '$path/epochs/$epoch'"
}

for replica in 1 2; do
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache'"
done
sql "INSERT INTO r1 VALUES (1)"
# Closes an epoch in the ordinary way, and `close_epoch` copies its record.
sql "DETACH TABLE r1"
sql "ATTACH TABLE r1"
sql "SELECT count() FROM r1"

echo "-- a statement that looks at the log finds it out, and then no other query is answered either"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
close_epoch 1
expect TABLE_IS_READ_ONLY "SYSTEM SYNC REPLICA r1"
expect TABLE_IS_READ_ONLY "SELECT count() FROM r1"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"

echo "-- the replica joins again by itself"
for _ in {1..300}; do
    [[ $(sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'") == 0 ]] && break
    sleep 0.1
done
sql "SELECT count() FROM r1"

echo "-- the same after an insert that was refused for this reason"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
close_epoch 1
expect TABLE_IS_READ_ONLY "INSERT INTO r1 VALUES (2)"
expect TABLE_IS_READ_ONLY "SELECT count() FROM r1"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
sql "SELECT count() FROM r2"

sql "DROP TABLE r1 SYNC"
sql "DROP TABLE r2 SYNC"
