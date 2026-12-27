#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: SYSTEM DROP REPLICA. The style check asks for it, also if only one table is concerned
# no-replicated-database: creates its own database with this engine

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

# Waits until the table knows that its name is gone.
function way_back()
{
    local end=$((SECONDS + 60)) reason
    while ((SECONDS < end)); do
        reason=$(sql "SELECT zookeeper_exception FROM system.replicas WHERE database = $1 AND table = '$2'")
        [[ $reason == *"was removed from the table"* ]] && break
        sleep 0.1
    done
    grep -o "drop this table and create it again\|Do not drop this table\|drop the database on this server and create it again\|another replica name in a database that is not Replicated" <<< "$reason"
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

echo "-- DROP TABLE is the way back only if it is not replicated"
sql "ATTACH TABLE r1"
way_back "currentDatabase()" r1
db="${CLICKHOUSE_DATABASE}_replicated"
sql "CREATE DATABASE $db ENGINE = Replicated('/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db', 's1', 'r1')"
sql "SET distributed_ddl_output_mode = 'none';
    CREATE TABLE $db.r4 (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
# The statement of the initiator and the one of ON CLUSTER find the table without creating it, and there is no such replica.
for on_cluster in "" "ON CLUSTER test_shard_localhost"; do
    sql "SYSTEM DROP DATABASE REPLICA $on_cluster 'r9' FROM SHARD 's1' FROM DATABASE $db WITH TABLES" | grep -o -m1 "Replica s1|r9 does not exist"
done
path4=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$db'")
replica4=$(sql "SELECT replica_name FROM system.replicas WHERE database = '$db'")
sql "SET distributed_ddl_output_mode = 'none'; DETACH TABLE $db.r4 PERMANENTLY"
sql "SYSTEM DROP REPLICA '$replica4' FROM ZKPATH '$path4'"
sql "SET distributed_ddl_output_mode = 'none'; ATTACH TABLE $db.r4"
way_back "'$db'" r4
sql "DROP DATABASE $db SYNC"
sql "CREATE TABLE r4 (k UInt64) ENGINE = SharedMergeTree('$path4', 'new') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "DROP TABLE r4 SYNC"

sql "ATTACH TABLE r2"
sql "DROP TABLE r1 SYNC"
sql "DROP TABLE r2 SYNC"
members
# This version does not delete the objects of a dropped table, so the one with a row stays.
sql "SELECT * FROM r3"
