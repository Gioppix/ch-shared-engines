#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: a replica writes its position every 10 to 20 seconds, and objects have to become old

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A sweep leaves objects alone that belong to nobody but are young. It is the last protection if anything else is wrong.
# The objects of one part go together, so one young object protects all of them.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 300))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Without new entries of the log, the sweeps end some time later.
function keep_sweeping()
{
    sql "INSERT INTO $1 VALUES (1000)"
}

# Ends when a sweep has ended that began after the call.
function wait_for_sweep()
{
    local now
    keep_sweeping "$1"
    now=$(sql "SELECT toUnixTimestamp(now())")
    sql "SYSTEM START CLEANUP $1"
    wait_for "SELECT toUInt64OrZero(extract(value, 'swept: ([0-9]+)')) > $now FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
}

function put()
{
    sql "INSERT INTO FUNCTION s3('$url$directory/$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SETTINGS s3_truncate_on_insert = 1 SELECT 'late'"
}

function count_objects()
{
    sql "SELECT count() FROM s3('$url$directory/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

# Only a table without recovery can have a lifetime of less than a day.
settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
    cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
    shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "CREATE TABLE r1 (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS $settings, shared_merge_tree_sweep_period = 1, shared_merge_tree_orphaned_objects_lifetime = 86400"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
prefix=$(sql "SELECT extract(value, 'prefix: ([^\\n]*)') FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
root_id=$(sql "SELECT extract(value, 'root id: ([0-9a-f]{32})') FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree' AND name = 'id'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
for i in 0 1; do sql "INSERT INTO r1 SELECT number + 100 * $i FROM numbers(100)"; done
sql "SYSTEM FLUSH LOGS blob_storage_log"
key=$(sql "SELECT min(remote_path) FROM system.blob_storage_log WHERE event_date >= yesterday() AND event_type = 'Upload'
    AND position(remote_path, '/$incarnation/') > 0 AND match(remote_path, '/i[0-9]+/0$')")
directory=${key%/0}
sql "OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1"
wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 FROM system.zookeeper WHERE path = '$path/log'"
count_objects

echo "-- both objects are young"
put 0
put 1
wait_for_sweep r1
count_objects

echo "-- one of them is still young"
sql "SYSTEM STOP CLEANUP r1"
sql "CREATE TABLE r2 (k UInt64) ENGINE = SharedMergeTree('$path', '2') ORDER BY k
    SETTINGS $settings, shared_merge_tree_sweep_period = 5, shared_merge_tree_orphaned_objects_lifetime = 20"
# If there are tables with recovery beside this one, the age counts from the newest mark and not from now.
marks=$(sed -E 's|([^:])/+|\1/|g' <<< "$url$prefix/recovery_cross/$root_id/mark-*")
is_old="SELECT (SELECT if(count() = 0, now(), max(_time)) FROM s3('$marks', 'clickhouse', 'clickhouse', 'One', 'x UInt8'))
    > (SELECT max(_time) FROM s3('$url$directory/0', 'clickhouse', 'clickhouse', 'One', 'x UInt8')) + 20"
wait_for "$is_old" &
while kill -0 $! 2> /dev/null; do put 1; done
wait
# The sweep can come late on a slow machine, so the object has to stay young until it has ended.
wait_for_sweep r2 &
while kill -0 $! 2> /dev/null; do put 1; done
wait
count_objects

echo "-- both are old"
keep_sweeping r2
wait_for "SELECT count() = 0 FROM s3('$url$directory/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
count_objects
sql "SELECT count(), sum(k) FROM r1 WHERE k < 1000 SETTINGS enable_filesystem_cache = 0"
