#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER
# long: the next try comes after 30 to 45 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A sweep that somebody has asked for with `SYSTEM START CLEANUP` can fail or be impossible at that moment. It is tried again soon, and not only when
# the next one is due, which is after a day.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_sweep_pause_after_list; SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function write_late_object()
{
    sql "INSERT INTO FUNCTION s3('$url$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT 'late'"
    sql "SELECT count() $object"
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
        cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
        shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_orphaned_objects_lifetime = 0"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
for k in 1 2; do sql "INSERT INTO t VALUES ($k)"; done
sql "SYSTEM FLUSH LOGS blob_storage_log"
key=$(sql "SELECT min(remote_path) FROM system.blob_storage_log WHERE event_date >= yesterday() AND event_type = 'Upload'
    AND position(remote_path, '/$incarnation/') > 0 AND match(remote_path, '/i[0-9]+/0$')")
object="FROM s3('$url${key%/0}/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
sql "SELECT count() $object"
# A sweep takes only what belongs to a closed epoch, or has a number below the last position that the replica has written.
sql "DETACH TABLE t SYNC"
sql "ATTACH TABLE t"
# The cleaner deletes two objects, which also count for the limit below.
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"
wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 FROM system.zookeeper WHERE path = '$path/log'"
sql "SELECT count() $object"
# The first sweep of a table is due at once, and the next one after a day.
wait_for "SELECT value LIKE '%swept: %' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
# Also where another table has a recovery. Then the age of an object counts from the newest mark.
sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"

echo "-- the session ends during the sweep"
# The next try does not wait for the period of the cleaner.
sql "ALTER TABLE t MODIFY SETTING cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
write_late_object
sql "SYSTEM ENABLE FAILPOINT smt_sweep_pause_after_list"
sql "SYSTEM START CLEANUP t"
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_sweep_pause_after_list PAUSE" || echo "timeout"
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM DISABLE FAILPOINT smt_sweep_pause_after_list"
wait_for "SELECT count() = 0 $object"

echo "-- the replica has deleted too many objects in the last hour"
sql "ALTER TABLE t MODIFY SETTING shared_merge_tree_max_deleted_objects_per_hour = 1"
write_late_object
sql "SYSTEM START CLEANUP t"
# Until the cleaner has seen the limit.
wait_for "SELECT count() = 1 FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 't'
    AND log_name LIKE '%SharedMergeTreeCleaner)' AND delayed AND NOT scheduled AND NOT executing"
sql "SELECT count() $object"
# The next try does not wait for the period because of a new entry either.
sql "INSERT INTO t VALUES (3)"
sql "ALTER TABLE t MODIFY SETTING shared_merge_tree_max_deleted_objects_per_hour = 0"
wait_for "SELECT count() = 0 $object"
sql "SELECT count(), sum(k) FROM t SETTINGS enable_filesystem_cache = 0"
