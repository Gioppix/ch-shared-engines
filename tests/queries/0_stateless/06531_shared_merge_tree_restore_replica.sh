#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: SYSTEM DROP REPLICA. The style check asks for it, also if only one table is concerned
# no-replicated-database: creates its own database with this engine

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SYSTEM RESTORE REPLICA joins again after the name of the replica was removed, and does nothing in any other state.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
db="${CLICKHOUSE_DATABASE}_replicated"
db_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function restore()
{
    sql "SYSTEM RESTORE REPLICA $1" | grep -oE "$2|\([A-Z_]{4,}\)$" | sort -u
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64 $3) ENGINE = SharedMergeTree('$path', '$2') ORDER BY k SETTINGS storage_policy = 's3_cache',
        shared_merge_tree_disable_merges_and_mutations_assignment = 1${settings:-}"
}

function wait_until_readonly()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "SELECT is_readonly AND zookeeper_exception LIKE '%$2%' FROM system.replicas WHERE database = currentDatabase() AND table = '$1'") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1 $2"
}

# What SYSTEM DROP REPLICA does on another server while this one has no session. The nodes are written by hand. The replica is 2.
function remove_name_of_running_replica()
{
    local epoch value
    epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '2'")
    value=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/closed_epochs' LIMIT 1")
    [[ $epoch =~ ^[0-9a-f]{32}$ ]] || exit 1
    $CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/members/2'; create '$path/closed_epochs/$epoch' '$value'; rmr '$path/epochs/$epoch'"
    wait_until_readonly "$1" "was removed from the table"
}

function check()
{
    sql "SYSTEM SYNC REPLICA $1; SELECT count(), sum(k) FROM $1"
}

create r1 1
create r2 2
sql "INSERT INTO r1 VALUES (1)"
restore r2 "is not readonly"

echo "-- the name was removed while the table was detached"
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "INSERT INTO r1 VALUES (2)"
sql "ATTACH TABLE r2"
sql "SELECT extract(zookeeper_exception, 'use (SYSTEM RESTORE REPLICA)') FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'"
sql "SET send_logs_level = 'information'; SYSTEM RESTORE REPLICA r2" | grep -oE "with [0-9]+ parts and [0-9]+ rows"
check r2
sql "INSERT INTO r2 VALUES (3)"
sql "OPTIMIZE TABLE r2 FINAL"
check r1

echo "-- the name was removed while the table was in use"
remove_name_of_running_replica r2
sql "INSERT INTO r1 VALUES (4)"
restore r2
check r2
sql "INSERT INTO r2 VALUES (5)"
check r1

echo "-- another table has the name"
remove_name_of_running_replica r2
create r3 2
restore r2 "belongs to another table"
# The operator reads the advice on this server first. DROP TABLE would drop the table on all servers of a Replicated database.
sql "SYSTEM DROP REPLICA '2' FROM TABLE r2" | grep -oE "Run this on another server|\([A-Z_]{4,}\)$" | sort -u
sql "DROP TABLE r3 SYNC"
restore r2
check r2

# The tables above stay, so that the audit after the test finds the record of each object. The ones that are dropped have no rows.
echo "-- the table was dropped, and then another one was created with the same definition"
path="${path}2"
# With recovery, the object storage says that it was dropped, see `06573_shared_merge_tree_restore_other_structure`.
settings=", shared_merge_tree_recovery_period_seconds = 0"
create r5 1
create r6 2
remove_name_of_running_replica r6
sql "DROP TABLE r5 SYNC"
restore r6 "Neither Keeper nor the object storage has a table with the path"
create r5 1
restore r6 "another one was created at the same path"
sql "SELECT name FROM system.zookeeper WHERE path = '$path/members'"
sql "DROP TABLE r5 SYNC"

echo "-- after a restart nobody knows which table it was, but the definition has to fit"
create r5 1 ", other UInt8"
sql "DETACH TABLE r6"
sql "ATTACH TABLE r6"
restore r6
sql "SELECT name FROM system.zookeeper WHERE path = '$path/members'"
sql "DROP TABLE r5 SYNC"
sql "DROP TABLE r6 SYNC"

echo "-- a Replicated database"
sql "CREATE DATABASE $db ENGINE = Replicated('$db_path', 's1', 'r1')"
sql "SET distributed_ddl_output_mode = 'none';
    CREATE TABLE $db.r4 (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
path4=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$db'")
replica4=$(sql "SELECT replica_name FROM system.replicas WHERE database = '$db'")
sql "SET distributed_ddl_output_mode = 'none'; DETACH TABLE $db.r4 PERMANENTLY"
sql "SYSTEM DROP REPLICA '$replica4' FROM ZKPATH '$path4'"
sql "SET distributed_ddl_output_mode = 'none'; ATTACH TABLE $db.r4"
# SYSTEM DROP DATABASE REPLICA has stopped after its first step. After the next start, the database does not run queries of other servers.
$CLICKHOUSE_KEEPER_CLIENT -q "set '$db_path/replicas/s1|r1' 'DROPPED'"
restore "$db.r4" "is marked as dropped"
sql "DETACH DATABASE $db SYNC"
sql "ATTACH DATABASE $db"
restore "$db.r4" "is marked as dropped"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path4/members'"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$db_path/replicas/s1|r1'"
restore "$db.r4" "SYSTEM RESTORE DATABASE REPLICA"
sql "SYSTEM RESTORE DATABASE REPLICA $db"
restore "$db.r4"
sql "SELECT count() FROM $db.r4"
sql "SELECT value LIKE '%$db_path%' FROM system.zookeeper WHERE path = '$path4/members'"
sql "DROP DATABASE $db SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path4') > 0"
