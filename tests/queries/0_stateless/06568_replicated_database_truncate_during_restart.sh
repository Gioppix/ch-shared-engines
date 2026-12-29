#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-replicated-database
# no-parallel: a failpoint
# no-replicated-database: creates its own databases with this engine

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Only one replica of a shard executes a `TRUNCATE` of a replicated table from the log of a `Replicated` database. A second execution by a replica
# that is late would remove the rows that were inserted since.

function sql()
{
    # Nobody waits for the replica that is late.
    $CLICKHOUSE_CLIENT --distributed_ddl_task_timeout 0 --distributed_ddl_output_mode none --insert_keeper_fault_injection_probability 0 \
        --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"' EXIT

function sync_databases()
{
    for database in "$@"; do
        sql "SYSTEM SYNC DATABASE REPLICA $database"
    done
}

function show()
{
    for database in "$@"; do
        sql "SYSTEM SYNC REPLICA $database.$table"
        sql "SELECT '${database#"${CLICKHOUSE_DATABASE}"_}', groupArray(k) FROM (SELECT k FROM $database.$table ORDER BY k)"
    done
}

db="$CLICKHOUSE_DATABASE"
for replica in s1_r1 s1_r2 s2_r1 s2_r2; do
    sql "CREATE DATABASE ${db}_$replica ENGINE = Replicated('/test/$CLICKHOUSE_DATABASE/db', '${replica%_*}', '${replica#*_}')"
done
sql "CREATE TABLE ${db}_s1_r1.t (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k"
sql "CREATE TABLE ${db}_s1_r1.source (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE MATERIALIZED VIEW ${db}_s1_r1.view ENGINE = ReplicatedMergeTree ORDER BY k AS SELECT k FROM ${db}_s1_r1.source"
sync_databases "${db}"_s{1,2}_r{1,2}

echo "-- the table is being restarted on one replica of each shard"
table=t
sql "INSERT INTO ${db}_s1_r1.t VALUES (1)"
sql "INSERT INTO ${db}_s2_r1.t VALUES (1)"
sql "SYSTEM ENABLE FAILPOINT restart_replica_fail_after_detach"
for shard in s1 s2; do
    sql "SYSTEM RESTART REPLICA ${db}_${shard}_r2.t" &
done
for _ in {1..100}; do
    [[ $(sql "SELECT count() FROM system.tables WHERE database IN ('${db}_s1_r2', '${db}_s2_r2') AND name = 't'") == 0 ]] && break
    sleep 0.05
done
sql "TRUNCATE TABLE ${db}_s1_r1.t"
sync_databases "${db}_s2_r1"
sql "INSERT INTO ${db}_s1_r1.t VALUES (2)"
sql "INSERT INTO ${db}_s2_r1.t VALUES (3)"
sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
wait
sync_databases "${db}"_s{1,2}_r2
show "${db}"_s{1,2}_r{1,2}

echo "-- the statement names a materialized view, and one replica of each shard is away"
sql "INSERT INTO ${db}_s1_r1.view VALUES (1)"
sql "INSERT INTO ${db}_s2_r1.view VALUES (1)"
sql "DETACH DATABASE ${db}_s1_r2"
sql "DETACH DATABASE ${db}_s2_r2"
sql "TRUNCATE TABLE ${db}_s1_r1.view"
sync_databases "${db}_s2_r1"
sql "INSERT INTO ${db}_s1_r1.view VALUES (2)"
sql "INSERT INTO ${db}_s2_r1.view VALUES (3)"
sql "ATTACH DATABASE ${db}_s1_r2"
sql "ATTACH DATABASE ${db}_s2_r2"
sync_databases "${db}"_s{1,2}_r2
for database in "${db}"_s{1,2}_r{1,2}; do
    table="\`$(sql "SELECT name FROM system.tables WHERE database = '$database' AND name LIKE '.inner%'")\`"
    show "$database"
done

for replica in s1_r1 s1_r2 s2_r1 s2_r2; do
    sql "DROP DATABASE ${db}_$replica SYNC"
done
