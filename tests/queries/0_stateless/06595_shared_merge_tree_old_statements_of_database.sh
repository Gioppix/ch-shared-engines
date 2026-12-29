#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: creates its own databases with this engine

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica of a `Replicated` database repeats the statements that it has missed. Another replica of its shard can have created the tables from a
# newer definition in the meantime, and then these statements must not touch the rows. The tables find that out by themselves, also if
# `DDLWorker` has not asked them.

db_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"
db="${CLICKHOUSE_DATABASE}_replicated"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none --distributed_ddl_task_timeout "${2:-0}" --insert_keeper_fault_injection_probability 0 \
        --async_insert 0 --database_replicated_allow_replicated_engine_arguments 3 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT ddl_worker_does_not_ask_the_table"' EXIT

# A table has the same UUID in all of them, so only one can be attached at a time.
sql "CREATE DATABASE ${db}_old ENGINE = Replicated('$db_path', 's2', 'old')"
sql "DETACH DATABASE ${db}_old"
sql "CREATE DATABASE ${db}_first ENGINE = Replicated('$db_path', 's1', 'r')"
tables=(truncated truncated_with_recovery deleted updated moved target)
for table in "${tables[@]}"; do
    recovery=0
    [[ $table == *_with_recovery ]] && recovery=10000
    sql "CREATE TABLE ${db}_first.$table (k UInt64, v UInt64)
        ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/{shard}/$table', '{replica}') PARTITION BY k ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $recovery"
done
sql "TRUNCATE TABLE ${db}_first.truncated"
sql "TRUNCATE TABLE ${db}_first.truncated_with_recovery"
sql "DELETE FROM ${db}_first.deleted WHERE 1"
sql "ALTER TABLE ${db}_first.updated UPDATE v = v + 1 WHERE 1"
sql "ALTER TABLE ${db}_first.moved MOVE PARTITION 1 TO TABLE ${db}_first.target"
sql "DETACH DATABASE ${db}_first"

echo "-- a new replica makes the tables from the newest definitions"
sql "CREATE DATABASE ${db}_new ENGINE = Replicated('$db_path', 's2', 'new')"
sql "SYSTEM SYNC DATABASE REPLICA ${db}_new"
for table in "${tables[@]}"; do sql "INSERT INTO ${db}_new.$table VALUES (1, 10), (2, 20)"; done
sql "DETACH DATABASE ${db}_new"

echo "-- the old one comes back"
sql "SYSTEM ENABLE FAILPOINT ddl_worker_does_not_ask_the_table"
sql "ATTACH DATABASE ${db}_old"
sql "SYSTEM SYNC DATABASE REPLICA ${db}_old" 60
for table in "${tables[@]}"; do
    sql "SYSTEM SYNC REPLICA ${db}_old.$table"
    sql "SELECT '$table', count(), sum(v) FROM ${db}_old.$table"
done
echo "-- and has reported all statements"
sql "SELECT count() > 10, countIf(NOT has(finished, 's2|old')) FROM
    (SELECT path, groupArray(name) AS finished FROM system.zookeeper
        WHERE path IN (SELECT '$db_path/log/' || name || '/finished' FROM system.zookeeper WHERE path = '$db_path/log') GROUP BY path)"

echo "-- a new statement is executed"
sql "ALTER TABLE ${db}_old.updated UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 2"
sql "SELECT sum(v) FROM ${db}_old.updated"

for name in old new first; do
    [[ $name == old ]] || sql "ATTACH DATABASE ${db}_$name"
    sql "DROP DATABASE ${db}_$name SYNC"
done
