#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: SYSTEM DROP REPLICA. The style check asks for it, also if only one table is concerned
# long: waits for the timeout of a session

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Who may use the name of a replica, and what happens to a replica whose name was removed.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function create()
{
    local name=$1 replica=$2
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $name (k UInt64) ENGINE = SharedMergeTree('$path/t', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache'" 2>&1
}

function expect()
{
    local error=$1
    shift
    local output
    output=$("$@" 2>&1)
    grep -o -m1 "($error)" <<< "$output" || echo "expected $error, got: $output"
}

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function replicas()
{
    sql "SELECT table, is_readonly, total_replicas, active_replicas, replaceAll(zookeeper_exception, currentDatabase(), 'default') FROM system.replicas WHERE database = currentDatabase() ORDER BY table"
}

echo "-- only a replica that is not connected can be dropped"
create r1 1
create r2 2
expect TABLE_WAS_NOT_DROPPED sql "SYSTEM DROP REPLICA '1' FROM TABLE r1"
expect TABLE_WAS_NOT_DROPPED sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "SYSTEM DROP REPLICA 'unknown' FROM TABLE r1"
replicas
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
replicas

echo "-- the dropped replica stays readonly, and can be created again"
sql "ATTACH TABLE r2"
replicas
expect TABLE_IS_READ_ONLY sql "SELECT count() FROM r2"
sql "SELECT name, total_rows FROM system.tables WHERE database = currentDatabase() ORDER BY name"
sql "DROP TABLE r2 SYNC"
create r2 2
replicas

echo "-- the table was dropped while a replica was detached"
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "DROP TABLE r1 SYNC"
sql "ATTACH TABLE r2"
replicas

echo "-- another table at the same path"
create r1 2
sql "DETACH TABLE r2"
sql "ATTACH TABLE r2"
sql "SELECT table, is_readonly, zookeeper_exception LIKE '%belongs to another table%' FROM system.replicas WHERE database = currentDatabase() ORDER BY table"
sql "DROP TABLE r2 SYNC"
replicas
sql "DROP TABLE r1 SYNC"

echo "-- another table takes the name of a replica that is gone"
create r1 1
sql "DETACH TABLE r1"
create r2 1
replicas
sql "ATTACH TABLE r1"
sql "SELECT table, is_readonly, zookeeper_exception LIKE '%belongs to another table%' FROM system.replicas WHERE database = currentDatabase() ORDER BY table"
sql "DROP TABLE r1 SYNC"
sql "DROP TABLE r2 SYNC"

echo "-- all replicas are dropped at the same time"
for _ in {1..5}; do
    for i in 1 2 3; do create "r$i" "$i" & done
    wait
    sql "SELECT count(), sum(is_readonly), min(total_replicas) FROM system.replicas WHERE database = currentDatabase()"
    for i in 1 2 3; do sql "DROP TABLE r$i SYNC" & done
    wait
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 't'"
done
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path/') > 0"
