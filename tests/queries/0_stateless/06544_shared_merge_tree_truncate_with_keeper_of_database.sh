#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: creates its own database with this engine

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Replicated` database in another Keeper cluster than the table cannot finish its entry in the commit of the table. An `Alias` leads to such
# a table. Then `TRUNCATE` is refused before it has dropped the first partition.

db="${CLICKHOUSE_DATABASE}_replicated"
path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --select_sequential_consistency 1 -q "$1" 2>&1
}

sql "CREATE TABLE t (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "CREATE DATABASE $db ENGINE = Replicated('zookeeper2:/test/$CLICKHOUSE_DATABASE/db', 's1', 'r1')"
sql "CREATE TABLE $db.a ENGINE = Alias('$CLICKHOUSE_DATABASE', 't')"
sql "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)"

sql "TRUNCATE TABLE $db.a" | grep -o -m1 "SUPPORT_IS_DISABLED"
sql "ALTER TABLE $db.a DROP PARTITION 1" | grep -o -m1 "SUPPORT_IS_DISABLED"
sql "SELECT p, k FROM t ORDER BY p"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: drop%'"

echo "-- without the database"
sql "TRUNCATE TABLE t"
sql "SELECT count() FROM t"
sql "INSERT INTO t VALUES (1, 1)"

sql "DROP DATABASE $db SYNC"
