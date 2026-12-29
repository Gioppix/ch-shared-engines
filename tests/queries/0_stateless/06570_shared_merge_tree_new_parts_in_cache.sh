#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: counts the requests of the whole server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A new part of another server is loaded into the filesystem cache in the background, with one request for the whole part. So the first
# query that reads it needs none. The two replicas are on one server and share the cache, but an insert does not write to it.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 \
        --optimize_throw_if_noop 1 --enable_parallel_replicas 0 --log_queries 1 --max_block_size 65536 --max_insert_block_size 65536 -q "$1"
}

function create()
{
    for replica in 1 2; do
        echo "CREATE TABLE ${1}_$replica (k UInt64, s String) ENGINE = SharedMergeTree('$path/$1', '$replica') ORDER BY k
            SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
                prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, $2;"
    done
}

function event()
{
    sql "SELECT sum(value) FROM system.events WHERE event = '$1'"
}

# What the second replica needs for a new part: the parts that it loads in the background, all requests to object storage, and whether the
# first query sends some of them. With a number of parts it waits until they are loaded.
function measure()
{
    local table=$1 change=$2 parts=$3 loaded gets
    loaded=$(event SharedMergeTreeNewPartsLoaded)
    gets=$(event DiskS3GetObject)
    sql "$change; SYSTEM SYNC REPLICA ${table}_2"
    for _ in {1..300}; do
        (( $(event SharedMergeTreeNewPartsLoaded) - loaded >= parts )) && break
        sleep 0.1
    done
    local id="$CLICKHOUSE_DATABASE-$table-$RANDOM$RANDOM"
    $CLICKHOUSE_CLIENT --enable_parallel_replicas 0 --log_queries 1 --query_id "$id" -q "SELECT count(), sum(k), sum(length(s)) FROM ${table}_2"
    echo "loaded: $(( $(event SharedMergeTreeNewPartsLoaded) - loaded ))"
    (( parts )) && echo "requests: $(( $(event DiskS3GetObject) - gets ))"
    sql "SYSTEM FLUSH LOGS query_log;
        SELECT 'the query sends requests: ' || (ProfileEvents['DiskS3GetObject'] > 0) FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id = '$id'"
}

function insert()
{
    echo "INSERT INTO ${1}_1 SELECT number, hex(sipHash128(number)) FROM numbers($2, 5000)"
}

sql "$(create t "shared_merge_tree_max_bytes_of_new_part_to_load = 4194304")
    $(create without_small_files "shared_merge_tree_max_bytes_of_small_files_in_log = 0")
    $(create too_large "shared_merge_tree_max_bytes_of_new_part_to_load = 1000")
    $(create disabled "shared_merge_tree_max_bytes_of_new_part_to_load = 0")"

echo "-- nobody has read the table on this replica"
measure t "$(insert t 0)" 0
echo "-- somebody has read it"
measure t "$(insert t 10000)" 1
echo "-- the part was merged"
measure t "OPTIMIZE TABLE t_1 FINAL" 0
echo "-- the log entry has no small files, so opening the part needs a request"
sql "SELECT count() FROM without_small_files_2"
measure without_small_files "$(insert without_small_files 0)" 1
echo "-- the part is larger than the limit"
sql "SELECT count() FROM too_large_2"
measure too_large "$(insert too_large 0)" 0
echo "-- the setting is off"
sql "SELECT count() FROM disabled_2"
measure disabled "$(insert disabled 0)" 0
