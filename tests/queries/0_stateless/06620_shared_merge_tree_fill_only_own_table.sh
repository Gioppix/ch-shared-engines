#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-parallel
# no-fasttest: needs S3
# no-replicated-database: a path without `{uuid}`
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement that fills a table must also have created it. Otherwise its rows are added to those of another statement: if it repeats one that
# has failed, or that still runs on another server, some rows would be there twice. The replica `2` stands for the other server.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
shared="ORDER BY k SETTINGS storage_policy = 's3_cache'"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --database_atomic_wait_for_drop_and_detach_synchronously 0 "${@:2}" -q "$1" 2>&1
}

function engine()
{
    echo "ENGINE = SharedMergeTree('$path/$1', '$2') $shared"
}

function refused()
{
    local output
    output=$(sql "$@")
    if [[ $output == *"already exists, so this statement cannot fill it"*"(REPLICA_ALREADY_EXISTS)"* ]]; then
        echo "refused"
    else
        echo "not refused: $output"
    fi
}

function cleanup()
{
    sql "
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send;
        SYSTEM DISABLE FAILPOINT smt_create_table_lose_reply;
        SYSTEM DISABLE FAILPOINT smt_create_table_throw_after_join;"
}
trap cleanup EXIT

sql "CREATE TABLE source (k UInt64) $(engine source 1)"
sql "INSERT INTO source SELECT number FROM numbers(1000)"

echo "-- the first statement fails after it has written some rows"
# One part for each row that is read, so there are rows before the error.
sql "CREATE TABLE failed $(engine failed 1) AS SELECT number + throwIf(number = 9) AS k FROM numbers(10)" \
    --max_threads 1 --max_insert_threads 1 --max_block_size 1 --min_insert_block_size_rows 1 --min_insert_block_size_bytes 1 \
    | grep -o -m1 "(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"
rows="SELECT number AS k FROM numbers(10)"
refused "CREATE TABLE failed $(engine failed 2) AS $rows"
refused "CREATE TABLE IF NOT EXISTS failed $(engine failed 2) AS $rows"
refused "CREATE OR REPLACE TABLE failed $(engine failed 2) AS $rows"
sql "EXISTS TABLE failed"
echo "-- a plain CREATE joins it"
sql "CREATE TABLE failed (k UInt64) $(engine failed 2)"
sql "SELECT count() BETWEEN 1 AND 9 FROM failed"

echo "-- the first statement still runs"
# Only the first insert stops there, so the second statement would end.
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_send"
sql "CREATE TABLE running $(engine running 1) AS SELECT k FROM source" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_send PAUSE"
refused "CREATE TABLE running_too $(engine running 2) AS SELECT k FROM source"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send"
wait
sql "SELECT count(), uniqExact(k) FROM running"

echo "-- POPULATE"
sql "CREATE MATERIALIZED VIEW view $(engine view 1) POPULATE AS SELECT k FROM source"
refused "CREATE MATERIALIZED VIEW view_too $(engine view 2) POPULATE AS SELECT k FROM source"
sql "CREATE MATERIALIZED VIEW view_too $(engine view 2) AS SELECT k FROM source"
sql "SELECT count(), uniqExact(k) FROM view_too"

echo "-- a table without rows"
sql "CREATE TABLE empty (k UInt64) $(engine empty 1)"
refused "CREATE TABLE empty_too $(engine empty 2) AS SELECT k FROM source"
sql "CREATE TABLE empty_too $(engine empty 2) EMPTY AS SELECT k FROM source"
sql "INSERT INTO empty_too SELECT k FROM source"
sql "SELECT count() FROM empty_too"

echo "-- the answer of Keeper to the creation is lost"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_lose_reply"
sql "CREATE TABLE lost_answer $(engine lost_answer 1) AS SELECT k FROM source"
sql "SELECT count(), uniqExact(k) FROM lost_answer"
sql "SYSTEM FLUSH LOGS text_log"
sql "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - 600
    AND message LIKE 'The interrupted creation of the table % at $path/lost_answer had succeeded'"

echo "-- the first statement has only created the table"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_throw_after_join"
sql "CREATE TABLE created $(engine created 1) AS SELECT k FROM source" | grep -o -m1 "(FAULT_INJECTED)"
refused "CREATE TABLE created $(engine created 1) AS SELECT k FROM source"
echo "-- the way in the message"
sql "CREATE TABLE created (k UInt64) $(engine created 1)"
sql "DROP TABLE created SYNC"
sql "CREATE TABLE created $(engine created 1) AS SELECT k FROM source"
sql "SELECT count(), uniqExact(k) FROM created"
