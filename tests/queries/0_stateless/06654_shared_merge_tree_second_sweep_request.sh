#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A second `SYSTEM START CLEANUP` comes while the sweep of the first one waits after an error. The list of that one can be older than what the second
# request is for, so another sweep follows at once. It does not wait for the next round, which a new entry of the log has scheduled after the whole period.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_requested_round; SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime;
    SYSTEM DISABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Runs a statement that requests a round of the cleaner, and waits until the steps of this round are done, the sweep as the last one.
function request_round()
{
    sql "SYSTEM ENABLE FAILPOINT smt_cleaner_pause_after_requested_round"
    sql "$1"
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_cleaner_pause_after_requested_round PAUSE" || echo "timeout"
}

# An object of a part that is gone already.
function write_late_object()
{
    sql "INSERT INTO FUNCTION s3('$url$1/$2', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SETTINGS s3_truncate_on_insert = 1 SELECT 'late'"
}

function objects_of()
{
    echo "FROM s3('$url$1/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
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
read -r first second <<< "$(sql "SELECT arrayStringConcat(arraySort(groupUniqArray(replaceRegexpOne(remote_path, '/0$', ''))), ' ') FROM system.blob_storage_log
    WHERE event_date >= yesterday() AND event_type = 'Upload' AND position(remote_path, '/$incarnation/') > 0 AND match(remote_path, '/i[0-9]+/0$')")"
sql "SELECT count() $(objects_of "$first")"
sql "SELECT count() $(objects_of "$second")"
# A sweep takes only what belongs to a closed epoch, or has a number below the last position that the replica has written.
sql "DETACH TABLE t SYNC"
sql "ATTACH TABLE t"
# Then the cleaner deletes both parts.
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"
wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 FROM system.zookeeper WHERE path = '$path/log'"
sql "SELECT count() $(objects_of "{$first,$second}")"
# The first sweep of a table is due at once, and the next one after a day.
wait_for "SELECT value LIKE '%swept: %' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
# The `ALTER` of a setting requests a sweep, too. It has to be over before the objects are written.
request_round "ALTER TABLE t MODIFY SETTING cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_requested_round"
# Also where another table has a recovery. Then the age of an object counts from the newest mark.
sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"

echo "-- the sweep of the first request cannot delete the objects, and waits"
for i in 0 1 2; do write_late_object "$first" $i; done
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"
sql "SYSTEM START CLEANUP t"
wait_for "SELECT value LIKE '%Injected failure of a request for 3 objects%' FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"

echo "-- an object that is not in its list, and the second request"
write_late_object "$second" 0
request_round "SYSTEM START CLEANUP t"
sql "SELECT count() $(objects_of "$first")"
# It schedules the next round.
sql "INSERT INTO t VALUES (3)"
sql "SYSTEM SYNC REPLICA t"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_requested_round"
wait_for "SELECT count() = 0 $(objects_of "$second")"
sql "SELECT count(), sum(k) FROM t SETTINGS enable_filesystem_cache = 0"
