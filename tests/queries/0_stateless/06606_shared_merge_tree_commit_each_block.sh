#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-async-insert
# no-fasttest: needs S3
# no-parallel: the failpoint stops the inserts of every query of the server
# no-async-insert: the blocks of an asynchronous insert are not those of the client

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An insert usually commits the parts of a block while the next block is prepared. Two settings ask for the commit before that.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
storage="ORDER BY k SETTINGS storage_policy = 's3_cache'"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --enable_parallel_replicas 0 "${@:2}" -q "$1"
}

echo "-- a view that joins its source sees the rows of the block"
sql "CREATE TABLE source (k UInt64, g UInt8) ENGINE = SharedMergeTree('$path/source', '1') $storage"
sql "CREATE TABLE blocks (k UInt64, g UInt8) ENGINE = Null"
sql "CREATE TABLE counts (k UInt64, rows UInt64) ENGINE = Memory"
sql "CREATE MATERIALIZED VIEW source_to_blocks TO blocks AS SELECT k, g FROM source"
sql "CREATE MATERIALIZED VIEW blocks_to_counts TO counts AS
    SELECT b.k AS k, count() AS rows FROM blocks AS b INNER JOIN source AS s ON s.g = b.g GROUP BY b.k"
trap 'sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"' EXIT
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit"
# With one thread, or if the rows are collected for the view, it would always run after the commit.
sql "INSERT INTO source SELECT 1, 0" --wait_for_part_commit_in_dependent_materialized_views 1 \
    --max_insert_delayed_streams_for_parallel_write 100 --parallel_view_processing 1 --max_threads 4 \
    --min_insert_block_size_rows 0 --min_insert_block_size_bytes 0 \
    --min_insert_block_size_rows_for_materialized_views 0 --min_insert_block_size_bytes_for_materialized_views 0 &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE"
# A view that does not wait for the commit finds nothing in this time.
sleep 1
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
wait
sql "SELECT k, rows FROM counts"

echo "-- the rows of a stream that goes on"
sql "CREATE TABLE stream (k UInt64, s String) ENGINE = SharedMergeTree('$path/stream', '1') $storage"
fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.fifo"
rm -f "$fifo"
mkfifo "$fifo"
sql "INSERT INTO stream FORMAT JSONEachRow" --max_insert_delayed_streams_for_parallel_write 100 --input_format_connection_handling 1 \
    --input_format_max_block_wait_ms 200 --min_insert_block_size_bytes 0 --min_insert_block_size_rows 0 < "$fifo" &
exec {stream_fd}>"$fifo"
# More than the buffer of a pipe, so the client has begun to read when this ends. Without the last newline: the client would take it for the
# beginning of the next row, and wait for the rest before it sends the block.
$CLICKHOUSE_LOCAL -q "SELECT number AS k, repeat('x', 1000) AS s FROM numbers(100) FORMAT JSONEachRow" | head -c -1 >&"$stream_fd"
end=$((SECONDS + 60))
while [[ $(sql "SELECT count() FROM stream") != 100 ]] && ((SECONDS < end)); do sleep 0.1; done
sql "SELECT count() FROM stream"
printf '\n{"k": 100, "s": ""}\n' >&"$stream_fd"
exec {stream_fd}>&-
wait
rm -f "$fifo"
sql "SELECT count() FROM stream"
