#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The same disk with an empty Keeper. Even with recovery disabled, CREATE must not hide an existing table.
function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$2', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $3"
}

function refuse()
{
    local result
    result=$(create "$1" "zookeeper2:$2" "$3")
    grep -o -m1 'SYSTEM RESTORE REPLICA' <<< "$result" || echo "Expected a refusal, got: $result"
}

path="/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
create original "$path" 30
sql "INSERT INTO original VALUES (1)"
refuse missing "$path" 0

# Test an empty node independently of the result for a missing node.
create another "${path}_empty" 30
auxiliary="/test/chroot/auxiliary_zookeeper2${path}_empty"
$CLICKHOUSE_KEEPER_CLIENT -q "touch '$auxiliary'"
sql "SELECT count() FROM system.zookeeper WHERE path = '/test/chroot/auxiliary_zookeeper2' AND name = '${path#/}_empty' AND numChildren = 0"
refuse empty "${path}_empty" 30
sql "SELECT count() FROM system.zookeeper WHERE path = '$auxiliary'"

# A second replica in the original Keeper can still join.
create second "$path" 30
sql "SELECT k FROM second"

# After the end of the first table, a new one can take the path.
create disposable "${path}_dropped" 30
sql "DROP TABLE disposable SYNC"
create fresh "${path}_dropped" 30
sql "SELECT count() FROM fresh"
sql "INSERT INTO fresh VALUES (2)"
sql "SELECT k FROM fresh"
