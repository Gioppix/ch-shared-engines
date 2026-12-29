#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: a failpoint
# no-replicated-database: creates its own databases with this engine

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# max_table_size_to_drop and max_partition_size_to_drop count all parts of the table, also directly after a start, when none of them is open.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
db="${CLICKHOUSE_DATABASE}_replicated"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --database_replicated_allow_replicated_engine_arguments 1 -q "$1" 2>&1 < /dev/null
}

function error()
{
    sql "$1" | grep -oE "\([A-Z_]+\)$|set max_table_size_to_drop = 0" | sort -u | paste -sd' '
}

function finish()
{
    sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
    sql "DROP DATABASE IF EXISTS ${db}1 SYNC SETTINGS max_table_size_to_drop = 0"
    sql "DROP DATABASE IF EXISTS ${db}2 SYNC SETTINGS max_table_size_to_drop = 0"
}
trap finish EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

sql "CREATE TABLE t (n UInt64) ENGINE = SharedMergeTree('$path/t', '1') ORDER BY n SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO t SELECT number FROM numbers(1000)"

echo "-- directly after a restart"
error "SYSTEM RESTART REPLICA t; DROP TABLE t SYNC SETTINGS max_table_size_to_drop = 1"
error "SYSTEM RESTART REPLICA t; TRUNCATE TABLE t SETTINGS max_table_size_to_drop = 1"
error "SYSTEM RESTART REPLICA t; ALTER TABLE t DROP PARTITION tuple() SETTINGS max_partition_size_to_drop = 1"
error "SYSTEM RESTART REPLICA t; ALTER TABLE t DROP PARTITION ALL SETTINGS max_partition_size_to_drop = 1"
error "SYSTEM RESTART REPLICA t; ALTER TABLE t DROP PART 'all_0_0_0' SETTINGS max_partition_size_to_drop = 1"
sql "SELECT count() FROM t"
sql "INSERT INTO t VALUES (1000)"
sql "SYSTEM RESTART REPLICA t; ALTER TABLE t DROP PART 'all_1_1_0'"
sql "SELECT count() FROM t"

echo "-- a table whose parts were never read"
sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_request"
sql "SYSTEM RESTART REPLICA t"
error "DROP TABLE t SYNC"
error "TRUNCATE TABLE t"
sql "DROP TABLE t SYNC SETTINGS max_table_size_to_drop = 0"
sql "EXISTS TABLE t"
sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"

echo "-- the name of the replica was removed, so there is only the local table"
sql "CREATE TABLE t (n UInt64) ENGINE = SharedMergeTree('$path/u', '1') ORDER BY n SETTINGS storage_policy = 's3_cache'"
sql "CREATE TABLE u (n UInt64) ENGINE = SharedMergeTree('$path/u', '2') ORDER BY n SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO u VALUES (1)"
sql "DETACH TABLE t SYNC"
sql "SYSTEM DROP REPLICA '1' FROM TABLE u"
sql "ATTACH TABLE t"
sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "DROP TABLE t SYNC SETTINGS max_table_size_to_drop = 1"
sql "SELECT count() FROM u"

echo "-- a secondary of a Replicated database does not refuse, and goes on with the next statement"
for i in 1 2; do sql "CREATE DATABASE $db$i ENGINE = Replicated('/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db', 's1', 'r$i')"; done
sql "CREATE TABLE ${db}1.t (n UInt64) ENGINE = SharedMergeTree('$path/{uuid}', '{database}') ORDER BY n SETTINGS storage_policy = 's3_cache'"
wait_for "EXISTS TABLE ${db}2.t"
sql "INSERT INTO ${db}1.t VALUES (1)"
error "DROP TABLE ${db}1.t SETTINGS max_table_size_to_drop = 1"
sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_request"
sql "SYSTEM RESTART REPLICA ${db}2.t"
sql "DROP TABLE ${db}1.t"
sql "CREATE TABLE ${db}1.next (n UInt64) ENGINE = MergeTree ORDER BY n"
wait_for "EXISTS TABLE ${db}2.next"
sql "EXISTS TABLE ${db}2.t"
sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
