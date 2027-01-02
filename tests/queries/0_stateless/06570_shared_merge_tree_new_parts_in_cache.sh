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

# The test is about the cache, so no random setting may switch it off.
with_cache="--enable_filesystem_cache 1 --read_from_filesystem_cache_if_exists_otherwise_bypass_cache 0"

function sql()
{
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT $with_cache --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 \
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

# The requests to object storage until a new part of a new table is loaded and read.
function count_requests_again()
{
    local table=$1 gets loaded
    sql "$(create "$table" "${settings[$2]}") SELECT count() FROM ${table}_2 FORMAT Null"
    loaded=$(event SharedMergeTreeNewPartsLoaded)
    gets=$(event DiskS3GetObject)
    # Fewer rows, because the last check below looks for the largest new file in the cache.
    sql "$(insert "$table" 0 3000); SYSTEM SYNC REPLICA ${table}_2"
    for _ in {1..600}; do
        (( $(event SharedMergeTreeNewPartsLoaded) - loaded >= 1 )) && break
        sleep 0.1
    done
    sql "SELECT sum(k), sum(length(s)) FROM ${table}_2 FORMAT Null"
    echo $(( $(event DiskS3GetObject) - gets ))
}

# What the second replica needs for a new part: the parts that it loads in the background, all requests to object storage, and whether the
# first query sends some of them. With a number of parts it waits until they are loaded.
function measure()
{
    local table=$1 change=$2 parts=$3 loaded gets requests again
    loaded=$(event SharedMergeTreeNewPartsLoaded)
    gets=$(event DiskS3GetObject)
    sql "$change; SYSTEM SYNC REPLICA ${table}_2"
    for _ in {1..600}; do
        (( $(event SharedMergeTreeNewPartsLoaded) - loaded >= parts )) && break
        sleep 0.1
    done
    local id="$CLICKHOUSE_DATABASE-$table-$RANDOM$RANDOM"
    # shellcheck disable=SC2086
    $CLICKHOUSE_CLIENT $with_cache --enable_parallel_replicas 0 --log_queries 1 --query_id "$id" -q "SELECT count(), sum(k), sum(length(s)) FROM ${table}_2"
    echo "loaded: $(( $(event SharedMergeTreeNewPartsLoaded) - loaded ))"
    if (( parts )); then
        requests=$(( $(event DiskS3GetObject) - gets ))
        # Idle tables of other tests send requests, too. They can only add some, so the smallest of several numbers is the one of the part.
        for i in {1..10}; do
            (( requests <= 1 )) && break
            again=$(count_requests_again "${table}_again_$i" "$table")
            (( again < requests )) && requests=$again
        done
        echo "requests: $requests"
    fi
    sql "SYSTEM FLUSH LOGS query_log;
        SELECT 'the query sends requests: ' || (ProfileEvents['DiskS3GetObject'] > 0) FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND query_id = '$id'"
}

function insert()
{
    echo "INSERT INTO ${1}_1 SELECT number, hex(sipHash128(number)) FROM numbers($2, ${3:-5000})"
}

declare -A settings=(
    [t]="shared_merge_tree_max_bytes_of_new_part_to_load = 4194304"
    [without_small_files]="shared_merge_tree_max_bytes_of_small_files_in_log = 0"
    [too_large]="shared_merge_tree_max_bytes_of_new_part_to_load = 1000"
    [disabled]="shared_merge_tree_max_bytes_of_new_part_to_load = 0"
    [merged]="shared_merge_tree_max_bytes_of_new_part_to_load = 4194304"
)
sql "$(for table in t without_small_files too_large disabled; do create "$table" "${settings[$table]}"; done)"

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

echo "-- after a merge, the archive is not in the cache any more, although nobody has deleted the object"
sql "$(create merged "${settings[merged]}") SELECT count() FROM merged_2 FORMAT Null"
sql "CREATE TABLE keys_before ENGINE = Memory AS SELECT DISTINCT key FROM system.filesystem_cache"
measure merged "$(insert merged 0)" 1
# No other test runs, so the largest new file is the part.
key=$(sql "SELECT key FROM system.filesystem_cache WHERE key NOT IN (keys_before) ORDER BY downloaded_size DESC LIMIT 1")
echo "in the cache: $(sql "SELECT count() > 0 FROM system.filesystem_cache WHERE key = '$key'")"
sql "$(insert merged 10000); OPTIMIZE TABLE merged_1 FINAL; SYSTEM SYNC REPLICA merged_2"
for _ in {1..600}; do
    in_cache=$(sql "SELECT count() > 0 FROM system.filesystem_cache WHERE key = '$key'")
    [[ $in_cache == 0 ]] && break
    sleep 0.1
done
echo "in the cache: $in_cache"
