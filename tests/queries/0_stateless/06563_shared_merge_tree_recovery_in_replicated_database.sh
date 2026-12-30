#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: creates its own database with this engine

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Replicated` database reports a `TRUNCATE` of a table with recovery only when the object storage has its log entry. The operations of the
# database that stop a second execution are committed before that, together with the entry.

db="${CLICKHOUSE_DATABASE}_replicated"
db_path="/test/$CLICKHOUSE_DATABASE/db"
result="${CLICKHOUSE_TMP}/truncate_$CLICKHOUSE_DATABASE.txt"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --database_replicated_allow_replicated_engine_arguments 3 "${@:2}" -q "$1" 2>&1
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT smt_updater_fail_at_request"
    sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
    sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
    sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
    sql "SYSTEM DISABLE FAILPOINT ddl_worker_short_wait_for_durability"
}
trap disable_failpoints EXIT

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function get_last_entry()
{
    sql "SELECT max(name) FROM system.zookeeper WHERE path = '$db_path/log'"
}

# Returns when it is committed.
function start_truncate()
{
    local before
    before=$(get_last_entry)
    sql "TRUNCATE TABLE $db.${2:-t}" --query_id "$1" > "$result" &
    wait_for "SELECT max(name) != '$before' FROM system.zookeeper WHERE path = '$db_path/log'"
    entry=$(get_last_entry)
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '$db_path/log/$entry' AND name = 'committed'"
}

function show_reports()
{
    sql "SELECT 'reported by', count() FROM system.zookeeper WHERE path = '$db_path/log/$entry/finished'"
}

function wait_for_report()
{
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '$db_path/log/$entry/finished'"
}

# It is committed, too, and waits. A second execution of the `TRUNCATE` would remove this row.
function insert_later()
{
    sql "INSERT INTO $db.${2:-t} VALUES ($1)" > /dev/null &
    wait_for "SELECT groupArray(k) = [$1] FROM $db.${2:-t}"
}

function kill_truncate()
{
    sql "KILL QUERY WHERE query_id = '$1' SYNC FORMAT Null"
    wait_for "SELECT count() = 0 FROM system.processes WHERE query_id = '$1'"
}

function get_error()
{
    # The own error is the last one.
    grep -oE "\([A-Z_]{8,}\)" "$result" | tail -n 1
}

sql "CREATE DATABASE $db ENGINE = Replicated('$db_path', 's1', 'r1')"
sql "CREATE TABLE $db.t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/{shard}/t', '{replica}') ORDER BY k
    SETTINGS storage_policy = 's3_cache', index_granularity = 8192, index_granularity_bytes = 10485760,
        shared_merge_tree_disable_merges_and_mutations_assignment = 1,
        shared_merge_tree_recovery_period_seconds = 10000"
# A server macro can override the shard name of the database.
table_path=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$db' AND table = 't'")
sql "CREATE TABLE $db.other (k UInt64) ENGINE = MergeTree ORDER BY k"
sql "CREATE TABLE $db.alias ENGINE = Alias('$db', 't')"
sql "CREATE MATERIALIZED VIEW $db.view ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/{shard}/view', '{replica}') ORDER BY k
    SETTINGS storage_policy = 's3_cache', index_granularity = 8192, index_granularity_bytes = 10485760,
        shared_merge_tree_recovery_period_seconds = 10000 AS SELECT k FROM $db.other"
# Keep a replica of both tables outside the database. After DROP we can still check their rows and the objects of the old parts.
for table in t view; do
    sql "CREATE TABLE ${table}_replica (k UInt64) ENGINE = SharedMergeTree('${table_path%/*}/$table', 'observer') ORDER BY k
        SETTINGS storage_policy = 's3_cache', index_granularity = 8192, index_granularity_bytes = 10485760,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            shared_merge_tree_recovery_period_seconds = 10000"
done
sql "CREATE TABLE $db.reuse (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/{shard}/reuse', '{replica}') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000"
sql "INSERT INTO $db.other VALUES (1)"

echo "-- the report waits"
sql "INSERT INTO $db.t VALUES (1)"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
start_truncate "${CLICKHOUSE_DATABASE}_1"
insert_later 2
show_reports
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
wait
cat "$result"
show_reports
sql "SELECT k FROM $db.t"

for table in alias view; do
    echo "-- the statement names another table: $table"
    sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
    start_truncate "${CLICKHOUSE_DATABASE}_$table" $table
    show_reports
    sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
    wait
    cat "$result"
    show_reports
    sql "SELECT count() FROM $db.$table"

    # The same, and it is killed.
    sql "INSERT INTO $db.$table VALUES (0)"
    sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
    start_truncate "${CLICKHOUSE_DATABASE}_killed_$table" $table
    insert_later 8 $table
    kill_truncate "${CLICKHOUSE_DATABASE}_killed_$table"
    show_reports
    sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
    wait
    wait_for_report
    show_reports
    sql "SELECT k FROM $db.$table"
    sql "DROP TABLE $db.$table"
done

echo "-- the statement is killed before that. The worker of the database reports it"
# The client of the object storage repeats the request, and only what waits for it can end that.
sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
start_truncate "${CLICKHOUSE_DATABASE}_2"
insert_later 3
kill_truncate "${CLICKHOUSE_DATABASE}_2"
get_error
show_reports
sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
wait
wait_for_report
show_reports
sql "SELECT k FROM $db.t"

echo "-- the same, and the worker cannot read the log of the table at first"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
start_truncate "${CLICKHOUSE_DATABASE}_unread"
insert_later 6
sql "SYSTEM ENABLE FAILPOINT smt_updater_fail_at_request"
errors=$(sql "SELECT sum(value) FROM system.errors WHERE name = 'KEEPER_EXCEPTION'")
sql "KILL QUERY WHERE query_id = '${CLICKHOUSE_DATABASE}_unread' SYNC FORMAT Null"
wait_for "SELECT sum(value) >= $errors + 3 FROM system.errors WHERE name = 'KEEPER_EXCEPTION'"
show_reports
sql "SYSTEM DISABLE FAILPOINT smt_updater_fail_at_request"
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
wait
wait_for_report
show_reports
sql "SELECT k FROM $db.t"

# In the first case, the worker waits already. In the second one, the restart ends the statement, and the worker takes the entry over while there
# is no table.
for first in kill restart; do
    echo "-- the table is restarted: $first"
    sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
    start_truncate "${CLICKHOUSE_DATABASE}_$first"
    insert_later 7
    [[ $first == kill ]] && kill_truncate "${CLICKHOUSE_DATABASE}_$first"
    # The table is detached as long as this is on, but for not more than ten seconds.
    sql "SYSTEM ENABLE FAILPOINT restart_replica_fail_after_detach"
    errors=$(sql "SELECT sum(value) FROM system.errors WHERE name = 'UNKNOWN_TABLE'")
    sql "SYSTEM RESTART REPLICA $db.t" &
    wait_for "SELECT sum(value) > $errors FROM system.errors WHERE name = 'UNKNOWN_TABLE'"
    sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
    wait
    show_reports
    sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
    wait_for_report
    show_reports
    wait_for "SELECT count() FROM $db.t"
    sql "SELECT k FROM $db.t"
done

echo "-- another statement was reported and still waits for its mutation. It does not stop the queue"
sql "CREATE TABLE $db.slow (k UInt64, v UInt64) ENGINE = ReplicatedMergeTree ORDER BY k"
sql "INSERT INTO $db.slow VALUES (1, 1)"
sql "SYSTEM STOP MERGES $db.slow"
sql "ALTER TABLE $db.slow MODIFY COLUMN v String" --query_id "${CLICKHOUSE_DATABASE}_slow" --alter_sync 2 &
wait_for "SELECT type = 'String' FROM system.columns WHERE database = '$db' AND table = 'slow' AND name = 'v'"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
start_truncate "${CLICKHOUSE_DATABASE}_beside"
truncate_pid=$!
show_reports
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
wait $truncate_pid
show_reports
sql "CREATE TABLE $db.next (k UInt64) ENGINE = MergeTree ORDER BY k" --database_replicated_initial_query_timeout_sec 30
sql "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'next'"
sql "SELECT count() FROM system.processes WHERE query_id = '${CLICKHOUSE_DATABASE}_slow'"
sql "SYSTEM START MERGES $db.slow"
wait
sql "SELECT * FROM $db.slow"
sql "DROP TABLE $db.slow"
sql "DROP TABLE $db.next"
sql "INSERT INTO $db.t VALUES (6)"

echo "-- the database is stopped before that"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
start_truncate "${CLICKHOUSE_DATABASE}_3"
insert_later 4
sql "DETACH DATABASE $db SYNC"
wait
show_reports
sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
sql "ATTACH DATABASE $db"
wait_for_report
show_reports
wait_for "SELECT count() FROM $db.t"
sql "SELECT k FROM $db.t"

echo "-- it takes too long, so the entry is never reported, and the next ones get through"
sql "SYSTEM ENABLE FAILPOINT ddl_worker_short_wait_for_durability"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
start_truncate "${CLICKHOUSE_DATABASE}_4"
wait
get_error
grep -o -m1 "The query was committed nevertheless" "$result"
sql "ALTER TABLE $db.other ADD COLUMN v UInt64"
sql "DROP TABLE $db.t"
sql "DROP TABLE $db.reuse"
sql "SELECT name FROM system.columns WHERE database = '$db' AND table = 'other' ORDER BY name"
sql "SELECT name FROM system.tables WHERE database = '$db'"
show_reports
disable_failpoints
# Dropping the last replica writes to the object storage, too.
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '${table_path%/*}' AND name = 'reuse'"
show_reports
sql "DROP DATABASE $db SYNC"
# The view has the row that was inserted after its `TRUNCATE`.
for table in t view; do
    sql "SYSTEM SYNC REPLICA ${table}_replica"
    sql "SELECT count() FROM ${table}_replica"
done

# The timed out entry did not prevent the drop from finishing. A new table at this path starts empty and can write again.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('${table_path%/*}/reuse', 'new') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000"
sql "SELECT count() FROM t"
sql "INSERT INTO t VALUES (5)"
sql "SELECT k FROM t"
rm "$result"
