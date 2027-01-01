#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: ON CLUSTER

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The queue of `ON CLUSTER` learns only after a statement that it was executed. If the server dies in between, the statement is executed again. It
# must not change the table twice, and has to be reported without an error. Here the server forgets each statement once.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
cluster="ON CLUSTER test_shard_localhost"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 1 --alter_sync 1 \
        --select_sequential_consistency 1 --allow_replace_partition_from_empty_source 1 --distributed_ddl_output_mode none "${@:2}" -q "$1" 2>&1 < /dev/null
}

function forget_and_run()
{
    sql "SYSTEM ENABLE FAILPOINT ddl_worker_forgets_on_cluster_query"
    sql "$1"
}

function get_error()
{
    sql "$1" "${@:3}" | grep -oE -m1 "$2" || echo "no error: $1"
}

function disable_failpoints()
{
    for name in ddl_worker_forgets_on_cluster_query ddl_worker_does_not_ask_the_table smt_drop_partition_pause_before_commit; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function create()
{
    # So that nothing removes the entries of the log before the test has looked at them.
    sql "CREATE TABLE $1 (p UInt64, v UInt64) ENGINE = SharedMergeTree('$path/$1', '1') PARTITION BY p ORDER BY p
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $2, cleanup_delay_period = 1000000,
            max_cleanup_delay_period = 1000000"
}

function show()
{
    sql "SELECT count(), sum(v) FROM $1"
}

# What the statements have written to the log of the table, each one once. With recovery, the first join has an `empty` entry.
function show_log()
{
    sql "SELECT arrayStringConcat(groupArray(type), ', ') FROM (SELECT extract(value, 'type: ([a-z ]+)') AS type FROM system.zookeeper
        WHERE path = '$path/$1/log' AND type NOT IN ('create', 'empty', 'insert', 'merge', 'mutate', 'forget mutation') ORDER BY name)"
}

for recovery in 0 10000; do
    t="t$recovery"
    echo "-- recovery period $recovery"
    create $t $recovery
    create source_$t $recovery
    sql "INSERT INTO $t VALUES (1, 1), (2, 2), (3, 3), (4, 4)"
    sql "INSERT INTO source_$t VALUES (5, 5)"
    forget_and_run "ALTER TABLE $t $cluster UPDATE v = v + 1 WHERE 1"
    show $t
    forget_and_run "ALTER TABLE $t $cluster UPDATE v = v + 1 WHERE p = 1, DELETE WHERE p = 4"
    show $t
    forget_and_run "ALTER TABLE $t $cluster ADD COLUMN c UInt64 DEFAULT 7"
    sql "ALTER TABLE source_$t ADD COLUMN c UInt64 DEFAULT 7"
    forget_and_run "ALTER TABLE $t $cluster ATTACH PARTITION 5 FROM source_$t"
    show $t
    forget_and_run "ALTER TABLE $t $cluster REPLACE PARTITION 5 FROM source_$t"
    forget_and_run "ALTER TABLE $t $cluster DETACH PARTITION 5"
    # ClickHouse refuses this one with ON CLUSTER, for all engines.
    sql "ALTER TABLE $t ATTACH PARTITION 5"
    show $t
    part=$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '$t' AND active AND partition = '1'")
    forget_and_run "ALTER TABLE $t $cluster DROP PART '$part'"
    [[ $recovery == 0 ]] && forget_and_run "ALTER TABLE $t $cluster MOVE PARTITION 5 TO TABLE source_$t"
    show $t
    show source_$t
    show_log $t

    # The rows are inserted before or after the second attempt.
    forget_and_run "TRUNCATE TABLE $t $cluster" &
    for _ in {1..600}; do
        [[ $(sql "SELECT count() FROM $t") == 0 ]] && break
        sleep 0.05
    done
    sql "INSERT INTO $t (p, v) VALUES (1, 10), (2, 20)"
    wait
    show $t
done

echo "-- statements that find nothing to change are marked too, because rows can come before the second attempt"
create empty 0
create other 0
for statement in "TRUNCATE TABLE empty $cluster" "ALTER TABLE empty $cluster DROP PARTITION 9" "ALTER TABLE empty $cluster DETACH PARTITION 9" \
    "ALTER TABLE empty $cluster MOVE PARTITION 9 TO TABLE other" "ALTER TABLE empty $cluster REPLACE PARTITION 9 FROM other" \
    "ALTER TABLE empty $cluster ATTACH PARTITION 9 FROM other" "ALTER TABLE empty $cluster ADD COLUMN IF NOT EXISTS v UInt64"; do
    forget_and_run "$statement"
done
sql "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '/clickhouse/task_queue/ddl/' || entry || '/executed_tables'
    FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.empty %')"

echo "-- the table looks itself"
sql "SYSTEM ENABLE FAILPOINT ddl_worker_does_not_ask_the_table"
forget_and_run "ALTER TABLE t0 $cluster UPDATE v = v + 1 WHERE 1"
forget_and_run "ALTER TABLE t0 $cluster ATTACH PARTITION 5 FROM source_t0"
forget_and_run "ALTER TABLE t0 $cluster DROP PARTITION 1"
sql "SYSTEM DISABLE FAILPOINT ddl_worker_does_not_ask_the_table"
show t0

echo "-- the queue deletes the entry, and with it the mark, while the server stands before the first of several commits"
create deleted 0
sql "INSERT INTO deleted VALUES (1, 1), (2, 2), (3, 3)"
sql "SYSTEM ENABLE FAILPOINT smt_drop_partition_pause_before_commit"
sql "TRUNCATE TABLE deleted $cluster" --distributed_ddl_task_timeout 0
sql "SYSTEM WAIT FAILPOINT smt_drop_partition_pause_before_commit PAUSE"
entry=$(sql "SELECT entry FROM system.distributed_ddl_queue WHERE query LIKE '% TABLE $CLICKHOUSE_DATABASE.deleted %' LIMIT 1")
# The queue keeps the entry as long as the session of the server lives.
sql "SYSTEM RECONNECT ZOOKEEPER"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '/clickhouse/task_queue/ddl/$entry'" 2>&1
sql "INSERT INTO deleted VALUES (1, 10), (2, 20), (3, 30)"
sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit"
# The queue executes one entry after the other.
sql "TRUNCATE TABLE empty $cluster"
show deleted

echo "-- refused, because it would have several commits"
get_error "ALTER TABLE t0 $cluster ATTACH PARTITION ALL FROM source_t0" "it has several commits"
get_error "ALTER TABLE t0 $cluster UPDATE v = v + 1 WHERE 1, DROP PARTITION 2" "it has several commits"
get_error "ALTER TABLE t0 $cluster DROP PARTITION 2, DROP PARTITION 5" "it has several commits"
show t0

echo "-- a mutation that fails after its commit is an error, although the entry is marked"
sql "CREATE TABLE text (s String) ENGINE = SharedMergeTree('$path/text', '1') ORDER BY tuple() SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO text VALUES ('abc')"
get_error "ALTER TABLE text $cluster MODIFY COLUMN s UInt64" "Cannot parse string 'abc' as UInt64" --distributed_ddl_output_mode throw
sql "SELECT count(), countIf(is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'text'"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'text' SYNC FORMAT Null"

for table in t0 t10000 source_t0 source_t10000; do sql "SYSTEM STOP MERGES $table"; done
