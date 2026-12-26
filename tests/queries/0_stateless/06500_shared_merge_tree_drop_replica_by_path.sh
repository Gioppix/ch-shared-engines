#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: SYSTEM DROP REPLICA. The style check asks for it, also if only one table is concerned

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SYSTEM DROP REPLICA with the path of a table. It never drops the table, also if no replica is left.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE r$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
}

function members()
{
    sql "SELECT groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$path/members' ORDER BY name)"
}

create 1
create 2
sql "INSERT INTO r1 VALUES (1)"
members

echo "-- a table of this server"
sql "SYSTEM DROP REPLICA '2' FROM ZKPATH '$path'" | grep -o -m1 "(TABLE_WAS_NOT_DROPPED)"
members

echo "-- a replica that is gone"
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM ZKPATH '$path'"
members

echo "-- the only one: the table and its data stay"
sql "DETACH TABLE r1"
sql "SYSTEM DROP REPLICA '1' FROM ZKPATH '$path'"
members
create 3
members
sql "SELECT * FROM r3"

for i in 1 2; do
    sql "ATTACH TABLE r$i"
    sql "DROP TABLE r$i SYNC"
done
sql "SELECT * FROM r3"
sql "DROP TABLE r3 SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path') > 0"
