#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: creates its own database with this engine

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper has lost a table, and its recovery is not finished. `DROP TABLE` takes only the local table then, so its unknown size does not matter.
# In a `Replicated` database it does: another server drops the table later without a check, and by then the recovery can be finished.

db="${CLICKHOUSE_DATABASE}_replicated"
settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, index_granularity = 8192, index_granularity_bytes = 10485760"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_error()
{
    sql "$1" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
}

sql "CREATE DATABASE $db ENGINE = Replicated('/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db', 's1', 'r1')"
sql "CREATE TABLE $db.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS $settings"
sql "INSERT INTO $db.t SELECT number FROM numbers(1000)"
# It returns when the object storage has the log up to it. Otherwise the insert could be too new for the recovery and become a detached part.
sql "ALTER TABLE $db.t ADD COLUMN v UInt8"
path=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$db' AND table = 't'")
[[ $path == /clickhouse/tables/* ]] || exit 1
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"

echo "-- a restore with a wrong definition leaves the recovery unfinished"
sql "ATTACH TABLE other UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64, v UInt8) ENGINE = SharedMergeTree('$path', 'other') PARTITION BY k ORDER BY k SETTINGS $settings"
get_error "SYSTEM RESTORE REPLICA other FORCE"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name LIKE 'recovering-%'"

echo "-- the table in the Replicated database has not read its parts"
sql "SYSTEM RESTART REPLICA $db.t"
get_error "DROP TABLE $db.t SETTINGS max_table_size_to_drop = 1"
sql "EXISTS TABLE $db.t"

echo "-- the other one goes"
sql "DROP TABLE other SYNC SETTINGS max_table_size_to_drop = 1"
sql "EXISTS TABLE other"

echo "-- and the recovery goes on"
sql "SYSTEM RESTORE REPLICA $db.t FORCE" > /dev/null
sql "SELECT count() FROM $db.t"

# The merge gate compares the table with the object storage after the test, so another replica stays.
sql "CREATE TABLE kept (k UInt64, v UInt8) ENGINE = SharedMergeTree('$path', 'kept') ORDER BY k SETTINGS $settings"
sql "SYSTEM SYNC REPLICA kept"
sql "DROP DATABASE $db SYNC SETTINGS max_table_size_to_drop = 0"
sql "SELECT count() FROM kept"
