#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: a path without `{uuid}`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Whoever creates a table again with other columns has to learn that the old one is still there, and not only that the columns are different.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --database_atomic_wait_for_drop_and_detach_synchronously 0 -q "$1" 2>&1
}

function create_is_refused()
{
    sql "CREATE TABLE $1 (k UInt64, v String) ENGINE = SharedMergeTree('$path/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'" \
        | grep -o -m1 "It belongs to the table with the UUID $uuid, which this server still has.*(REPLICA_ALREADY_EXISTS)" \
        | sed "s/$uuid/of the old table/; s/still has.*(/still has (/"
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO t SELECT number FROM numbers(1000)"
uuid=$(sql "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't'")

echo "-- dropped without SYNC"
sql "DROP TABLE t"
create_is_refused t
sql "UNDROP TABLE t"
sql "SELECT count(), sum(k) FROM t"

echo "-- detached"
sql "DETACH TABLE t"
create_is_refused new
sql "ATTACH TABLE t"
sql "SELECT count(), sum(k) FROM t"

echo "-- CREATE TABLE ... AS SELECT that has ended with an error"
# The rows go to a temporary table first, which is dropped then. The setting says whether the statement waits until it is gone.
function create_as_select()
{
    $CLICKHOUSE_CLIENT --database_atomic_wait_for_drop_and_detach_synchronously "$2" -q "
        CREATE TABLE $1 ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k SETTINGS storage_policy = 's3_cache' AS SELECT $3" 2>&1 \
        | grep -o -m1 -E "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO|\((REPLICA_ALREADY_EXISTS|INCOMPATIBLE_COLUMNS)\)"
}
create_as_select later 0 "throwIf(number = 0) AS k FROM numbers(1000)"
create_as_select later 0 "number AS k, 'x' AS v FROM numbers(1000)"
create_as_select at_once 1 "throwIf(number = 0) AS k FROM numbers(1000)"
create_as_select at_once 1 "number AS k, 'x' AS v FROM numbers(1000)"
sql "SELECT count(), sum(k), any(v) FROM at_once"
