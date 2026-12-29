#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SYSTEM RESTART REPLICA takes the inner table of a view out of the catalog for some time. A TRUNCATE of the view at this moment has to wait
# for it, or to fail: it must not be confirmed while the rows are still there. A DROP must not leave the inner table behind.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1 < /dev/null
}

# Without the start of a client, because the restart gives up after 10 seconds.
function http()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "$1"
}
trap 'http "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"' EXIT

# Of the views.
database="$CLICKHOUSE_DATABASE"
# Without a random granularity, which would differ in a Replicated database.
settings="storage_policy = 's3_cache', index_granularity = 8192, index_granularity_bytes = 10485760"

function count_inner()
{
    http "SELECT count() FROM system.tables WHERE database = '$database' AND name = '$inner'"
}

# Sets inner and restart. When this returns, the inner table is not in the catalog, and it comes back when the failpoint is disabled.
# The second argument is the number of rows. The merge gate compares the tables of this test with the object storage after it, and the objects of
# a table that was dropped with rows are still there then. So a view that is dropped has none.
function create_and_restart()
{
    sql "SET distributed_ddl_output_mode = 'none'; CREATE MATERIALIZED VIEW $database.$1 ENGINE = SharedMergeTree ORDER BY n SETTINGS $settings
        AS SELECT n FROM source"
    inner=".inner_id.$(sql "SELECT uuid FROM system.tables WHERE database = '$database' AND name = '$1'")"
    sql "INSERT INTO source SELECT number FROM numbers(${2:-10})"
    http "SYSTEM ENABLE FAILPOINT restart_replica_fail_after_detach"
    http "SYSTEM RESTART REPLICA $database.\`$inner\`" | grep -oE "\([A-Z_]+\)" &
    restart=$!
    while kill -0 "$restart" 2> /dev/null && [[ $(count_inner) == 1 ]]; do sleep 0.1; done
}

# Runs the statement, with the settings of the second argument, while the inner table is not in the catalog. Lets the restart succeed when
# the statement has started.
function run_during_restart()
{
    local query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$RANDOM"
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL&query_id=$query_id$2" -d "$1" | grep -oE "\([A-Z_]+\)" | tail -n 1 &
    local query=$!
    while kill -0 "$query" 2> /dev/null && [[ $(http "SELECT count() FROM system.processes WHERE query_id = '$query_id'") == 0 ]]; do
        sleep 0.1
    done
    http "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
    wait "$query" "$restart"
}

sql "CREATE TABLE source (n UInt64) ENGINE = MergeTree ORDER BY n"

echo "-- TRUNCATE during a restart"
create_and_restart v
count_inner
run_during_restart "TRUNCATE TABLE v"
count_inner
sql "SELECT count() FROM v"
sql "INSERT INTO source VALUES (1)"
sql "SELECT count() FROM v"

echo "-- TRUNCATE after a restart that has failed"
create_and_restart w
wait "$restart"
sql "TRUNCATE TABLE w" | grep -oE "\([A-Z_]+\)$" | tail -n 1
http "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
sql "ATTACH TABLE \`$inner\`"
sql "SELECT count() FROM w"
sql "TRUNCATE TABLE w"
sql "SELECT count() FROM w"

echo "-- the inner table is detached permanently: TRUNCATE fails, DROP leaves it and says so"
sql "INSERT INTO source VALUES (2)"
sql "DETACH TABLE \`$inner\` PERMANENTLY SYNC"
sql "TRUNCATE TABLE w" | grep -oE "\([A-Z_]+\)$" | tail -n 1
sql "SET send_logs_level = 'warning'; DROP TABLE w SYNC" | grep -oE "was not dropped together|\([A-Z_]+\)$"
sql "ATTACH TABLE \`$inner\`"
sql "SELECT count() FROM \`$inner\`"

echo "-- an inner table of another engine that is detached: TRUNCATE does not wait or fail, as before"
# With ON CLUSTER, because the worker for it looks for the inner table too. A database of its own, since a Replicated one ignores ON CLUSTER.
other="${CLICKHOUSE_DATABASE}_other"
sql "CREATE DATABASE $other ENGINE = Atomic"
sql "CREATE MATERIALIZED VIEW $other.m ENGINE = MergeTree ORDER BY n AS SELECT n FROM source"
inner=".inner_id.$(sql "SELECT uuid FROM system.tables WHERE database = '$other' AND name = 'm'")"
sql "DETACH TABLE $other.\`$inner\` PERMANENTLY SYNC"
sql "TRUNCATE TABLE $other.m" | grep -oE "\([A-Z_]+\)$"
sql "TRUNCATE TABLE $other.m ON CLUSTER test_shard_localhost SETTINGS distributed_ddl_output_mode = 'throw' FORMAT Null" | grep -oE "\([A-Z_]+\)$"
sql "DROP DATABASE $other SYNC"

echo "-- DROP during a restart"
create_and_restart x 0
run_during_restart "DROP TABLE x"
count_inner

echo "-- DROP SYNC during a restart"
create_and_restart y 0
run_during_restart "DROP TABLE y SYNC"
count_inner

echo "-- a DROP during a restart checks the size of the inner table, and a refused one leaves the view as it is"
create_and_restart u
run_during_restart "DROP TABLE u" "&max_table_size_to_drop=1"
count_inner
sql "INSERT INTO source VALUES (100)"
sql "SELECT count() FROM u"

echo "-- CREATE OR REPLACE during a restart checks the size of the inner table that it would drop"
create_and_restart z
run_during_restart "CREATE OR REPLACE MATERIALIZED VIEW z ENGINE = SharedMergeTree ORDER BY n SETTINGS storage_policy = 's3_cache'
    AS SELECT n FROM source" "&max_table_size_to_drop=1"
count_inner
sql "SELECT count() FROM z"

echo "-- in a Replicated database, a TRUNCATE during a restart counts for all servers of the shard"
# Otherwise a server that executes the entry later would remove the rows that were inserted since.
database="${CLICKHOUSE_DATABASE}_replicated"
database_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"
sql "CREATE DATABASE $database ENGINE = Replicated('$database_path', 's1', 'r1')"
create_and_restart r
count_inner
run_during_restart "TRUNCATE TABLE $database.r" "&distributed_ddl_output_mode=none"
sql "SELECT count() FROM $database.r"
entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$database_path/log'")
sql "SELECT name FROM system.zookeeper WHERE path = '$database_path/log/$entry/shards/s1' AND name = 'executed'"
# Another replica stays for the merge gate.
path=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$database'")
[[ $path == /clickhouse/tables/* ]] || exit 1
sql "CREATE TABLE kept (n UInt64) ENGINE = SharedMergeTree('$path', 'kept') ORDER BY n SETTINGS $settings"
sql "DROP DATABASE $database SYNC"
