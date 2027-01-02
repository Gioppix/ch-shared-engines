#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: enables failpoints, which work for all tables of the server
# long: waits for several rounds of the task that deletes

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table was dropped, and then Keeper has lost its data before the objects were deleted. `SYSTEM RELEASE DROPPED TABLES` finds them. The statement is about a
# whole disk, so this test has a place of its own in the bucket.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")
disk="disk_$CLICKHOUSE_TEST_UNIQUE_NAME"
# The Keeper that was lost.
lost_root=$($CLICKHOUSE_CLIENT -q "SELECT lower(hex(randomString(16)))")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime; SYSTEM DISABLE FAILPOINT smt_another_root_is_silent"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

function objects()
{
    echo "s3('$place$1', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

function count_blobs()
{
    sql "SELECT count() FROM $(objects "*/$1/*/*/*")"
}

function show_recovery_objects()
{
    # How the chain is divided depends on the time.
    sql "SELECT arrayStringConcat(arraySort(groupUniqArray(extract(_file, '^[a-z]+') AS kind IN ('first', 'delta', 'segment', 'base') ? 'chain' : kind)), ' ')
        FROM $(objects "recovery/$1/*")"
}

function read_object()
{
    sql "SELECT * FROM s3('${place}$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') FORMAT RawBLOB"
}

function write_object()
{
    $CLICKHOUSE_CLIENT --s3_truncate_on_insert 1 -q "INSERT INTO FUNCTION s3('${place}$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') FORMAT RawBLOB"
}

# A sign of life is empty.
function write_sign()
{
    curl --silent --show-error --fail --request PUT --data-binary "" --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" \
        "${place}recovery_cross/$lost_root/alive"
}

function delete_object()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$1"
}

# As if the object came from the other Keeper.
function move_to_lost_root()
{
    local content
    content=$(read_object "$1")
    sed "/^x-checksum: /d; s/^root id: .*/root id: $lost_root/" <<< "$content" | write_object "$1"
}

function forget_registration()
{
    # The cleaner can add its lease at the same moment.
    for _ in {1..100}; do
        [[ $(sql "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation = '$1'") == 0 ]] && break
        $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$root/dropped_tables/$1'" > /dev/null 2>&1
    done
}

function release()
{
    $CLICKHOUSE_CLIENT --format JSONEachRow -q "SYSTEM RELEASE DROPPED TABLES $disk $1" 2>&1 | $CLICKHOUSE_LOCAL --input-format JSONEachRow \
        --structure "path String, incarnation String, root_id String, drop_time Nullable(DateTime), last_sign_time Nullable(DateTime), rows Nullable(UInt64),
            bytes Nullable(UInt64), state String, reason String" \
        -q "SELECT replaceOne(path, '$path/', ''), root_id = '$lost_root', drop_time IS NOT NULL, last_sign_time IS NOT NULL, rows, bytes > 0, state,
                extract(reason, 'dropped under this Keeper|is in use|has left no sign of life')
            FROM table ORDER BY path"
}

function is_registered()
{
    sql "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation IN ('$gone', '$before')"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') PARTITION BY intDiv(k, 10) ORDER BY k
        SETTINGS disk = disk(name = '$disk', type = s3, endpoint = '$place', access_key_id = 'clickhouse', secret_access_key = 'clickhouse'),
            shared_merge_tree_recovery_period_seconds = ${2:-1000}, shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_bytes_for_wide_part = 1000000000"
    sql "INSERT INTO $1 VALUES (1), (2), (10)"
    # Waits until the object storage has everything.
    sql "ALTER TABLE $1 DROP PARTITION 1"
}

sql "CREATE TABLE somewhere (k UInt64) ENGINE = SharedMergeTree('$path/somewhere', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO somewhere VALUES (1)"
bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$(get_incarnation somewhere)'")
bucket=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket")
place="$bucket$CLICKHOUSE_TEST_UNIQUE_NAME/"
own_root=$(sql "SELECT extract(value, 'root id: ([0-9a-f]{32})') FROM system.zookeeper WHERE path = '$root' AND name = 'id'")

create kept
create waker 0
create own
sql "DROP TABLE own SYNC"

# It was recovered before, so it uses objects of the table before it.
create gone
before=$(get_incarnation gone)
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/gone'"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'gone'"
sql "DETACH TABLE gone"
sql "ATTACH TABLE gone"
sql "SYSTEM RESTORE REPLICA gone FORCE"
gone=$(get_incarnation gone)
sql "INSERT INTO gone VALUES (3), (11)"
sql "ALTER TABLE gone DROP PARTITION 1"
sql "DROP TABLE gone SYNC"
forget_registration "$gone"
for object in "$gone/table" "$gone/end" "$before/end"; do move_to_lost_root "recovery/$object"; done

# Nothing in the object storage says that this one was dropped.
create without_recovery 0
without_recovery=$(get_incarnation without_recovery)
sql "DROP TABLE without_recovery SYNC"
forget_registration "$without_recovery"
move_to_lost_root "recovery/$without_recovery/table"

# Keeper was lost before the end of this `DROP`, so this one can be recovered.
create unfinished
unfinished=$(get_incarnation unfinished)
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/unfinished'"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/tables/$unfinished'"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'unfinished'"
sql "DROP TABLE unfinished SYNC"
move_to_lost_root "recovery/$unfinished/table"

function show_all()
{
    echo "$(count_blobs "$gone") $(count_blobs "$before") $(count_blobs "$without_recovery") $(count_blobs "$unfinished") $(sql "SELECT count(), sum(k) FROM kept
        SETTINGS enable_filesystem_cache = 0")"
}
show_all

echo "-- the other Keeper has left no sign, or it is in use"
release EXECUTE
write_sign
release EXECUTE
is_registered

echo "-- it is lost, and without EXECUTE the statement only looks"
sql "SYSTEM ENABLE FAILPOINT smt_another_root_is_silent"
release
is_registered
show_recovery_objects "$gone"

echo "-- both rights are needed for all tables"
user="user_$CLICKHOUSE_DATABASE"
sql "CREATE USER OR REPLACE $user IDENTIFIED WITH plaintext_password BY 'secret'"
function release_as_user()
{
    $CLICKHOUSE_CLIENT --user "$user" --password "secret" -q "SYSTEM RELEASE DROPPED TABLES $disk EXECUTE" 2>&1 | grep -oE "have the grant [A-Z ]+ ON [^ ]+" | uniq
}
release_as_user
sql "GRANT SYSTEM RESTORE REPLICA ON *.* TO $user; GRANT DROP TABLE ON $CLICKHOUSE_DATABASE.* TO $user"
release_as_user
sql "DROP USER $user"
is_registered

echo "-- released, but the other Keeper could still come back"
sql "SYSTEM RELEASE DROPPED TABLES $disk EXECUTE" > /dev/null
sql "SYSTEM DISABLE FAILPOINT smt_another_root_is_silent"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
# The cleaner looks only once per hour otherwise.
sql "DROP TABLE waker SYNC"
wait_for "SELECT last_error LIKE '%whose last sign of life is % seconds old. Its data is deleted only after 604800 seconds without one' FROM system.shared_merge_tree_dropped
    WHERE incarnation = '$gone'"
is_registered
show_all
show_recovery_objects "$gone"

echo "-- it does not"
sql "SYSTEM ENABLE FAILPOINT smt_another_root_is_silent"
wait_for "SELECT count() = 0 FROM $(objects "*/{$gone,$before}/*/*/*")"
wait_for "SELECT count() = 0 FROM $(objects "recovery/{$gone,$before}/tabl*")"
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE prefix LIKE '%$CLICKHOUSE_TEST_UNIQUE_NAME%'"
show_all
show_recovery_objects "$gone"
show_recovery_objects "$before"
read_object "recovery/$gone/after-drop" | grep -v "^x-checksum: " | sed "s/$lost_root/the lost one/; s/$own_root/this one/"
release

sql "DROP TABLE kept SYNC"
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE prefix LIKE '%$CLICKHOUSE_TEST_UNIQUE_NAME%'"
# The audit does not know these objects, because it reads only the common place, where `somewhere` stays.
for object in $(sql "SELECT DISTINCT substring(_path, position(_path, '/') + 1) FROM $(objects "**")"); do delete_object "$bucket$object"; done
# The list does not have empty objects.
delete_object "${place}recovery_cross/$lost_root/alive"
sql "SYSTEM STOP MERGES somewhere"
