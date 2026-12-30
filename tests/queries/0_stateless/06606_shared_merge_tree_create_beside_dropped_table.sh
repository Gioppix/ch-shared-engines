#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: a path without `{uuid}`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server still has a table after `DROP TABLE` without `SYNC` and after `DETACH TABLE`. A new table with the same path and name of the replica
# must not get its rows and its name.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --database_atomic_wait_for_drop_and_detach_synchronously 0 -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path', '$2') ORDER BY k SETTINGS storage_policy = 's3_cache'"
}

function create_is_refused()
{
    create "$1" 1 | grep -o -m1 "It belongs to the table with the UUID $uuid, which this server still has.*(REPLICA_ALREADY_EXISTS)" \
        | sed "s/$uuid/of the old table/; s/still has.*(/still has (/"
}

create t 1
sql "INSERT INTO t SELECT number FROM numbers(1000)"
uuid=$(sql "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't'")

echo "-- dropped without SYNC"
sql "DROP TABLE t"
create_is_refused t
create_is_refused new
sql "UNDROP TABLE t"
sql "INSERT INTO t VALUES (1000)"
sql "SELECT count(), sum(k) FROM t"

echo "-- detached"
sql "DETACH TABLE t"
# The database refuses the same name before it asks the engine.
create t 1 | grep -o -m1 "TABLE_ALREADY_EXISTS"
create_is_refused new
sql "ATTACH TABLE t"
sql "INSERT INTO t VALUES (1001)"
sql "SELECT count(), sum(k) FROM t"

echo "-- another replica can still join"
create new 2
sql "SYSTEM SYNC REPLICA new"
sql "SELECT count(), sum(k) FROM new"

echo "-- dropped with SYNC"
# Without rows, because the objects of a dropped table are deleted a little later, and the audit after the test would find them.
path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/empty"
create empty 1
sql "DROP TABLE empty SYNC"
create empty 1
sql "INSERT INTO empty VALUES (5)"
sql "SELECT count(), sum(k) FROM empty"
