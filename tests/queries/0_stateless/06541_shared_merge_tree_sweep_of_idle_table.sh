#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: an object has to become old

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An upload that was given up can arrive in the quiet period, 7 sweep periods after the last write. Its object is too young for the
# sweeps of this time, and nobody writes to the table again. The sweeps have to go on until it is old.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 90))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

positions="path IN (SELECT concat('$path/epochs/', name) FROM system.zookeeper WHERE path = '$path/epochs') AND name = 'position'"
# The log entries and the positions decide when the quiet period begins.
last_change="greatest((SELECT max(mtime) FROM system.zookeeper WHERE path = '$path/log'), (SELECT max(mtime) FROM system.zookeeper WHERE $positions))"

# Only a table without recovery can have a lifetime of less than a day.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
        cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
        shared_merge_tree_disable_merges_and_mutations_assignment = 1,
        shared_merge_tree_sweep_period = 3, shared_merge_tree_orphaned_objects_lifetime = 20"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
for i in 0 1; do sql "INSERT INTO t SELECT number + 100 * $i FROM numbers(100)"; done
sql "SYSTEM FLUSH LOGS blob_storage_log"
key=$(sql "SELECT min(remote_path) FROM system.blob_storage_log WHERE event_date >= yesterday() AND event_type = 'Upload'
    AND position(remote_path, '/$incarnation/') > 0 AND match(remote_path, '/i[0-9]+/0$')")
count_objects="SELECT count() FROM s3('$url${key%/0}/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"

echo "-- the objects of a merged part are deleted, and the replica has nothing more to write"
sql "OPTIMIZE TABLE t SETTINGS optimize_throw_if_noop = 1"
wait_for "SELECT ($count_objects) = 0"
wait_for "SELECT (SELECT max(toUInt64(extract(name, '[0-9]+$'))) FROM system.zookeeper WHERE path = '$path/log')
    = (SELECT max(toUInt64OrZero(extract(value, 'applied: ([0-9]+)'))) FROM system.zookeeper WHERE $positions)"
changed=$(sql "SELECT $last_change")
sql "$count_objects"

echo "-- its upload arrives a second time"
wait_for "SELECT now() >= toDateTime('$changed') + 10"
sql "INSERT INTO FUNCTION s3('$url$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT 'late'"
sql "$count_objects"

echo "-- it is deleted without a write"
wait_for "SELECT ($count_objects) = 0"
sql "$count_objects"
sql "SELECT $last_change = toDateTime('$changed')"

echo "-- a damaged time of the last sweep does not end the sweeps"
damaged="swept: 9223372036854775807"
changed_value="replaceRegexpOne(value, 'swept: [0-9]+', '$damaged')"
sql "SELECT $changed_value LIKE '%$damaged%' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
sql "INSERT INTO system.zookeeper (name, path, value)
    SELECT name, '$path', $changed_value FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
wait_for "SELECT value LIKE '%swept: %' AND value NOT LIKE '%$damaged%' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
sql "SELECT count(), sum(k) FROM t SETTINGS enable_filesystem_cache = 0"
