#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper starts with a copy of its data from the moment when the table was just created by an older version, and its recovery was not on yet. The object
# storage has more. A new replica must not take the table for an empty one. With a table of this version: 06656.

parent="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
path="$parent/t"
failpoint=smt_create_table_throw_before_recovery_is_on

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_create_table_leaves_recovery_starting; SYSTEM DISABLE FAILPOINT $failpoint"' EXIT

function create()
{
    sql "CREATE TABLE t_$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') PARTITION BY k ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1"
}

function show_recovery()
{
    sql "SELECT extract(value, 'state: ([a-z]+)'), extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$path' AND name = 'recovery'"
}

sql "SYSTEM ENABLE FAILPOINT smt_create_table_leaves_recovery_starting"
sql "SYSTEM ENABLE FAILPOINT $failpoint"
create 1 | grep -o -m1 "Injected failure before recovery is turned on"
show_recovery
sql "CREATE TABLE nodes (path String, name String, value String, depth UInt8) ENGINE = Memory"
sql "INSERT INTO nodes SELECT path, name, value, 0 FROM system.zookeeper WHERE path = '$parent' AND name = 't'"
for depth in {0..3}; do
    sql "INSERT INTO nodes SELECT path, name, value, $depth + 1 FROM system.zookeeper
        WHERE path IN (SELECT path || '/' || name FROM nodes WHERE depth = $depth)"
done
sql "SELECT max(depth) BETWEEN 1 AND 3 FROM nodes"

create 1
sql "INSERT INTO t_1 VALUES (1), (2), (3)"
# It returns when the object storage has the log up to this entry.
sql "ALTER TABLE t_1 DROP PARTITION 2"
sql "DETACH TABLE t_1"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "INSERT INTO system.zookeeper (path, name, value) SELECT path, name, value FROM nodes ORDER BY depth"
show_recovery

echo "-- a new replica"
create 2 | grep -oE "Cannot create a replica of the table|\([A-Z_]{4,}\)" | sort -u
sql "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_2'"
sql "SELECT name FROM system.zookeeper WHERE path = '$path/members'"
show_recovery

echo "-- the operator recovers the table"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "ATTACH TABLE t_1"
sql "SYSTEM RESTORE REPLICA t_1 FORCE"
sql "SELECT groupArray(k) FROM (SELECT k FROM t_1 ORDER BY k)"
