#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server, and ends its session with Keeper
# long: a server writes a mark every 30 seconds

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper starts with an older copy of its data, and nothing has happened to these tables since the copy was made. So their own logs show no
# difference, only the marks do. The cleaner and the sweep of a table in use may not delete anything then. The marks belong to a bucket and a
# prefix, and this test has a prefix of its own.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime; SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# After `SYSTEM RECONNECT ZOOKEEPER`, the table can still have the old session for a moment. A round that is requested then only comes after the period.
function wait_for_session()
{
    wait_for "SELECT count() FROM system.zookeeper WHERE name = 'active' AND path IN (
            SELECT concat('$path/$1/epochs/', name) FROM system.zookeeper WHERE path = '$path/$1/epochs')
        AND ephemeralOwner = (SELECT client_id FROM system.zookeeper_connection WHERE name = 'default')"
    # The server uses this session now.
    wait_for "SYSTEM SYNC REPLICA $1; SELECT 1"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

function objects()
{
    echo "s3('$place$1', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

function delete_object()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$1"
}

# The parts that were inserted, without the merged ones.
function inserted()
{
    objects "*/${incarnations[$1]}/*/i*/0"
}

# The rows differ each time, otherwise the inserts would be deduplicated.
function merge_two_parts()
{
    for k in "$2" $(($2 + 1)); do sql "INSERT INTO $1 VALUES ($k)"; done
    sql "OPTIMIZE TABLE $1 FINAL SETTINGS optimize_throw_if_noop = 1"
}

declare -A incarnations
declare -A orphans
# One object belongs to nobody afterwards, like one of an upload that has arrived too late.
function create_with_orphan()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k
        SETTINGS disk = disk(type = s3, endpoint = '$place', access_key_id = 'clickhouse', secret_access_key = 'clickhouse'),
            shared_merge_tree_recovery_period_seconds = $2, shared_merge_tree_orphaned_objects_lifetime = $3, shared_merge_tree_sweep_period = 1,
            min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0, old_parts_lifetime = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    incarnations[$1]=$(get_incarnation "$1")
    merge_two_parts "$1" 1
    orphans[$1]=$(sql "SELECT concat('$bucket', substring(_path, position(_path, '/') + 1)) FROM $(inserted "$1") ORDER BY _path LIMIT 1")
    wait_for "SELECT count() = 0 FROM $(inserted "$1")"
    sql "INSERT INTO FUNCTION s3('${orphans[$1]}', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT 'late'"
}

sql "CREATE TABLE somewhere (k UInt64) ENGINE = SharedMergeTree('$path/somewhere', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO somewhere VALUES (1)"
bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$(get_incarnation somewhere)'")
bucket=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket")
place="$bucket$CLICKHOUSE_TEST_UNIQUE_NAME/"
root_id=$(sql "SELECT extract(value, 'root id: ([0-9a-f]{32})') FROM system.zookeeper WHERE path = '$root' AND name = 'id'")

for table in with_recovery without_recovery; do
    create_with_orphan $table $([[ $table == with_recovery ]] && echo 1 || echo 0) 86400
    sql "SYSTEM STOP CLEANUP $table"
    merge_two_parts $table 3
    # The cleaner never removes the newest entry of the log. If it belonged to the merge, a round would only append another entry after it.
    sql "INSERT INTO $table VALUES (5)"
    # A replica reports only every 10 to 20 seconds which entries it has applied. Before that, a round finds nothing that could go.
    wait_for "SELECT countIf(state = 'ready') = 3 FROM system.shared_merge_tree_garbage WHERE database = currentDatabase() AND table = '$table'"
    sql "SELECT count() FROM $(inserted $table)"
done

echo "-- a mark that this Keeper does not know"
wait_for "SELECT count() > 0 FROM $(objects "recovery_cross/$root_id/mark-*")"
number=$(sql "SELECT toUInt64(substring(max(_file), 6)) FROM $(objects "recovery_cross/$root_id/mark-*")")
mark="${place}recovery_cross/$root_id/mark-$(printf '%020d' $((number + 20)))"
sql "INSERT INTO FUNCTION s3('$mark', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SELECT concat('format version: 1\nid: ', lower(hex(randomString(16))), '\n')"
# What was proven counts for the session.
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
for table in with_recovery without_recovery; do
    wait_for_session "$table"
    sql "SYSTEM START CLEANUP $table"
    # It is written at the end of a round, after the sweep.
    wait_for "SELECT value LIKE '%Keeper has started with an older copy of its data%' FROM system.zookeeper WHERE path = '$path/$table' AND name = 'last_cleaning'"
    sql "SELECT count() FROM $(inserted $table)"
    # From here on, only what somebody asks for is done soon.
    sql "SYSTEM STOP CLEANUP $table"
    sql "ALTER TABLE $table MODIFY SETTING cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
done

echo "-- Keeper has all its data again, and proves it with the next mark"
delete_object "$mark"
sql "SYSTEM RECONNECT ZOOKEEPER"
for table in with_recovery without_recovery; do
    wait_for_session "$table"
    sql "SYSTEM START CLEANUP $table"
done
for table in with_recovery without_recovery; do
    # The part of the last insert. No sweep looks at a table with recovery yet, so its orphan stays as well.
    left=$([[ $table == with_recovery ]] && echo 2 || echo 1)
    wait_for "SELECT count() = $left FROM $(inserted $table)"
    wait_for "SELECT value NOT LIKE '%error%' FROM system.zookeeper WHERE path = '$path/$table' AND name = 'last_cleaning'"
    sql "SELECT count(), sum(k) FROM $table"
done
sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"

echo "-- an object is old if the newest mark is so much younger, whatever the clock of Keeper says"
create_with_orphan aged 0 20
written=$(sql "SELECT toUnixTimestamp(_time) FROM s3('${orphans[aged]}', 'clickhouse', 'clickhouse', 'One', 'x UInt8')")
wait_for "SELECT count() = 0 FROM $(inserted aged)"
sql "SYSTEM FLUSH LOGS blob_storage_log"
sql "SELECT count() > 0 FROM $(objects "recovery_cross/$root_id/mark-*") WHERE toUnixTimestamp(_time) BETWEEN $written + 20 AND
    (SELECT toUnixTimestamp(max(event_time)) FROM system.blob_storage_log
        WHERE event_date >= yesterday() AND event_type = 'Delete' AND remote_path != '' AND endsWith('${orphans[aged]}', remote_path))"
sql "SELECT count(), sum(k) FROM aged"

# The audit after the test knows only the common place, where `somewhere` stays.
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
for table in with_recovery without_recovery aged; do sql "DROP TABLE $table SYNC"; done
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE prefix LIKE '%$CLICKHOUSE_TEST_UNIQUE_NAME%'"
# These objects stay for ever, so that nobody recovers the tables. The audit does not know them, because it reads only one place.
for object in $(sql "SELECT DISTINCT substring(_path, position(_path, '/') + 1) FROM $(objects "recovery/*/*")"); do delete_object "$bucket$object"; done
sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
sql "SYSTEM STOP MERGES somewhere"
