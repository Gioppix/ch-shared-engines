#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The objects of merged parts are deleted as soon as all replicas have applied the merge and no query reads the parts any more. The
# delay by `old_parts_lifetime` is switched off, so that nothing else protects them.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# How many objects of the parts $1 (an array) were deleted, and how many of other parts of this table.
function show_deleted()
{
    sql "SYSTEM FLUSH LOGS blob_storage_log"
    sql "WITH arrayMap(uid -> concat('/', replaceOne(uid, '-', '/'), '/'), $1) AS uids
        SELECT uniqExactIf(remote_path, arrayExists(uid -> position(remote_path, uid) > 0, uids)),
            uniqExactIf(remote_path, NOT arrayExists(uid -> position(remote_path, uid) > 0, uids))
        FROM system.blob_storage_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND event_type = 'Delete' AND error = ''
            AND position(remote_path, '/$incarnation/') > 0 AND position(remote_path, '/recovery/') = 0"
}

function uids()
{
    sql "SELECT groupArray(extract(value, 'uid: ([0-9a-z-]+)')) FROM system.zookeeper WHERE path = '$path/parts'"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
for i in 0 1 2; do sql "INSERT INTO r1 SELECT number + 100 * $i FROM numbers(100)"; done
sql "SYSTEM SYNC REPLICA r2"
sources=$(uids)

# Reads one part after the other, and does not end before it is killed.
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-reader" --max_threads 1 --max_block_size 1 --function_sleep_max_microseconds_per_block 0 \
    -q "SELECT sum(k) FROM r1 WHERE sleepEachRow(3) = 0 FORMAT Null" > /dev/null 2>&1 &
wait_for "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-reader' AND read_rows > 0"
sql "OPTIMIZE TABLE r2 SETTINGS optimize_throw_if_noop = 1"
merge=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")

echo "-- a query on r1 reads the sources of the merge, so only the older entries of the log go"
wait_for "SELECT groupArray(name) = ['$merge'] FROM system.zookeeper WHERE path = '$path/log'"
show_deleted "$sources"

echo "-- the query has ended: the sources are deleted, and an empty entry takes the place of the merge"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-reader' SYNC FORMAT Null"
wait
wait_for "SELECT groupArray(name > '$merge' AND value LIKE '%type: empty%') = [1] FROM system.zookeeper WHERE path = '$path/log'"
show_deleted "$sources"
sql "SELECT value LIKE '%uid%' FROM system.zookeeper WHERE path = '$path' AND name = 'cleaning'"

echo "-- the table has all rows, also if they are read past the cache"
for i in 1 2; do sql "SELECT count(), sum(k) FROM r$i SETTINGS enable_filesystem_cache = 0"; done
sql "DETACH TABLE r1; ATTACH TABLE r1"
sql "SELECT count(), sum(k) FROM r1 SETTINGS enable_filesystem_cache = 0"
