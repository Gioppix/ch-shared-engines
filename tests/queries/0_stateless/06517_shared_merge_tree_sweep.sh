#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An upload can arrive after its attempt was given up and its objects were deleted. No record names such an object. A sweep deletes it,
# but nothing at all if it finds more of them than expected.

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

function show_last_sweep()
{
    sql "SELECT DISTINCT replaceRegexpOne(last_sweep_error, 'One of them is .*', '') FROM system.shared_merge_tree_epochs WHERE database = currentDatabase()"
}

function count_late_objects()
{
    # The merged part has another letter.
    sql "SELECT count() FROM s3('$url${prefix}*/$incarnation/*/i*/0', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

# Only a table without recovery can have such a short lifetime.
settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
    cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
    shared_merge_tree_disable_merges_and_mutations_assignment = 1,
    shared_merge_tree_sweep_period = 1, shared_merge_tree_orphaned_objects_lifetime = 0"
sql "CREATE TABLE r1 (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS $settings, shared_merge_tree_max_orphaned_parts_in_sweep = 1"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
for i in 0 1; do sql "INSERT INTO r1 SELECT number + 100 * $i FROM numbers(100)"; done
sql "SYSTEM FLUSH LOGS blob_storage_log"
mapfile -t keys < <(sql "SELECT DISTINCT remote_path FROM system.blob_storage_log WHERE event_date >= yesterday() AND event_type = 'Upload'
    AND position(remote_path, '/$incarnation/') > 0 AND match(remote_path, '/i[0-9]+/0$') ORDER BY remote_path")
prefix=${keys[0]%%[0-9a-f][0-9a-f]/"$incarnation"/*}
echo "${#keys[@]}"
count_late_objects

sql "OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1"
wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 FROM system.zookeeper WHERE path = '$path/log'"
count_late_objects

echo "-- the objects of two parts come back, and only one is allowed"
sql "SYSTEM STOP CLEANUP r1"
for key in "${keys[@]}"; do
    sql "INSERT INTO FUNCTION s3('$url$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT 'late'"
done
# Where there are marks of the recovery, the age of an object counts from the newest one. Otherwise the sweep could see only the first object.
written=$(sql "SELECT toUnixTimestamp(max(_time)) FROM s3('$url${prefix}*/$incarnation/*/i*/0', 'clickhouse', 'clickhouse', 'One', 'x UInt8')")
wait_for "SELECT count() = 0 OR toUnixTimestamp(max(_time)) > $written FROM s3('$url${prefix}recovery_cross/*/mark-*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
sql "SYSTEM START CLEANUP r1"
wait_for "SELECT value LIKE '%sweep error%' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
show_last_sweep
count_late_objects

echo "-- another replica allows more"
sql "SYSTEM STOP CLEANUP r1"
sql "CREATE TABLE r2 (k UInt64) ENGINE = SharedMergeTree('$path', '2') ORDER BY k SETTINGS $settings"
sql "SYSTEM START CLEANUP r2"
wait_for "SELECT value NOT LIKE '%sweep error%' AND value LIKE '%swept: %' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
count_late_objects
for i in 1 2; do sql "SELECT count(), sum(k) FROM r$i SETTINGS enable_filesystem_cache = 0"; done
