#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables failpoints, which work for all tables of the server

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The objects of a dropped table with recovery are deleted, except for the few that say how it ended. But only if the object storage
# proves that this side has dropped the table and that nobody has begun to recover it.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
root="/clickhouse/shared_merge_tree"
other=$(printf 'f%.0s' {1..32})

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_dropped_tables_have_no_lifetime smt_drop_table_throw_before_cleanup \
        smt_dropped_table_throw_after_index smt_dropped_table_throw_after_chain smt_dropped_table_throw_after_marker; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# With such a long period, only the statements and the drop write to the object storage. Sets incarnation and url, the place of all
# objects of the disk.
function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', 'r') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            shared_merge_tree_recovery_period_seconds = ${2:-10000},
            min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_bytes_for_wide_part = 1000000000"
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'")
    url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
    url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
}

function objects()
{
    echo "s3('$url$1', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

# The number of blobs, the entry in the index, and the kinds of the other objects.
function show_objects()
{
    sql "SELECT (SELECT count() FROM $(objects "*/$incarnation/*/*/*")), (SELECT count() FROM $(objects "recovery_index/*/$incarnation")),
        (SELECT arrayStringConcat(arraySort(groupUniqArray(extract(_file, '^[a-z]+'))), ' ') FROM $(objects "recovery/$incarnation/*"))"
}

function write_object()
{
    sql "INSERT INTO FUNCTION s3('${url}recovery/$incarnation/$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
        SETTINGS s3_truncate_on_insert = 1 SELECT '$2'"
}

function delete_object()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" \
        "${url}recovery/$incarnation/$1"
}

function wait_for_error()
{
    wait_for "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation' AND last_error LIKE '%$1%'"
}

function wait_until_gone()
{
    wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation'"
}

# The end of a drop wakes the task that deletes. When this table is gone, the task has gone through the whole list.
function wake()
{
    local incarnation url
    create "waker$1" 0
    sql "DROP TABLE waker$1 SYNC"
    wait_until_gone
}

echo "-- something does not fit, so everything stays"
declare -A incarnations
cases=(no_end successor other_root damaged_end predecessors attempt unknown)
for name in "${cases[@]}"; do
    create "$name"
    incarnations[$name]=$incarnation
    sql "INSERT INTO $name VALUES (1)"
    sql "INSERT INTO $name VALUES (2)"
    sql "ALTER TABLE $name DROP PART 'all_0_0_0'"
    sql "DROP TABLE $name SYNC"
done
root_id=$(sql "SELECT extract(value, 'root id: ([0-9a-f]+)') FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$incarnation'")
declare -A messages=(
    [no_end]="that says that it was dropped, so its data stays"
    [successor]="was recovered as $other"
    [other_root]="was dropped under the root with the id $other"
    [damaged_end]="CORRUPTED_DATA"
    [predecessors]="CORRUPTED_DATA"
    [attempt]="CORRUPTED_DATA"
    [unknown]="has the object delta-1, which this version does not know, so its data stays"
)
for name in "${cases[@]}"; do
    incarnation=${incarnations[$name]}
    case $name in
        no_end) delete_object end ;;
        successor) write_object end "format version: 1\ndecision: successor\nroot id: $other\nsuccessor: $other\n" ;;
        other_root) write_object end "format version: 1\ndecision: dropped\nroot id: $other\n" ;;
        damaged_end) write_object end "format version: 1\ndecision: drop" ;;
        predecessors) write_object predecessors "x" ;;
        attempt) write_object "attempt-$other" "x" ;;
        unknown) write_object "delta-1" "x" ;;
    esac
done
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
wake 1
for name in "${cases[@]}"; do
    incarnation=${incarnations[$name]}
    wait_for_error "${messages[$name]}"
    echo "$name $(show_objects)"
done

echo "-- without the obstacle, everything goes, except for what was decided"
for name in "${cases[@]}"; do
    incarnation=${incarnations[$name]}
    case $name in
        no_end|successor|other_root|damaged_end) write_object end "format version: 1\ndecision: dropped\nroot id: $root_id\n" ;;
        predecessors) delete_object predecessors ;;
        # It has stopped after its first object, so there is nothing to clean.
        attempt) write_object "attempt-$other" "format version: 1\nroot id: $other\n" ;;
        unknown) delete_object "delta-1" ;;
    esac
    wait_until_gone
    echo "$name $(show_objects)"
done

echo "-- another table uses an object, so the log stays, too"
create used
sql "INSERT INTO used VALUES (1)"
sql "INSERT INTO used VALUES (2)"
uid=$(sql "SELECT _path FROM $(objects "*/$incarnation/*/i*/*") ORDER BY _path LIMIT 1" | awk -F/ '{print $(NF-2) "-" $(NF-1)}')
sql "INSERT INTO system.zookeeper (name, path, value) VALUES
    ('$other-c0', '$root/refs/$uid', 'format version: 1\nincarnation: $other\nT: $path/other\nown blobs: 1\nown bytes: 1\n')"
sql "DROP TABLE used SYNC"
wait_for "SELECT count() = 1 FROM $(objects "*/$incarnation/*/*/*")"
wake 2
show_objects

echo "-- the server stops between the last steps"
for step in index chain marker; do sql "SYSTEM ENABLE FAILPOINT smt_dropped_table_throw_after_$step"; done
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/refs/$uid/$other-c0'"
wait_for_error "Injected failure while the last objects"
show_objects
sql "SYSTEM DISABLE FAILPOINT smt_dropped_table_throw_after_index"
wait_for "SELECT count() = 0 FROM $(objects "recovery/$incarnation/{delta,first}-*")"
show_objects
# A writer that was stalled.
write_object "delta-0000000001-00000000000000000777" "x"
sql "SYSTEM DISABLE FAILPOINT smt_dropped_table_throw_after_chain"
wait_for "SELECT count() = 0 FROM $(objects "recovery/$incarnation/tabl*")"
show_objects
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$incarnation'"
sql "SYSTEM DISABLE FAILPOINT smt_dropped_table_throw_after_marker"
wait_until_gone
show_objects

echo "-- the drop was interrupted: the cleaner writes the rest of the log and the end, unless the table was recovered or this is another service"
# The server that drops the tables stops before it writes anything to the object storage, and the cleaner stops after that. A `DROP` compares the
# table with the object storage before it begins, so what does not fit has to come later. Until then the cleaner leaves the new tables alone.
create neighbour 0
sql "CREATE TABLE neighbour_2 (k UInt64) ENGINE = SharedMergeTree('$path/neighbour', 'r2') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
sql "SYSTEM ENABLE FAILPOINT smt_drop_table_throw_before_cleanup"
for name in interrupted recovered other_service; do
    create "$name"
    incarnations[$name]=$incarnation
    sql "INSERT INTO $name VALUES (1)"
    sql "DROP TABLE $name SYNC" &
done
for name in interrupted recovered other_service; do
    incarnation=${incarnations[$name]}
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/$name' AND name = 'dropping-$incarnation'"
    [[ $name == recovered ]] && write_object end "format version: 1\ndecision: successor\nroot id: $other\nsuccessor: $other\n"
    if [[ $name == other_service ]]; then
        table_object=$(sql "SELECT x FROM s3('${url}recovery/$incarnation/table', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') FORMAT TSV")
        delete_object table
    fi
    show_objects
done
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
# Each `DROP` that ends wakes the cleaner, which looks only once per hour otherwise. This one is not the last replica, so it does not stop.
sql "DROP TABLE neighbour_2 SYNC"
incarnation=${incarnations[interrupted]}
wait_for_error "Injected failure before the nodes"
show_objects
incarnation=${incarnations[recovered]}
wait_for_error "was recovered as $other"
write_object end "format version: 1\ndecision: dropped\nroot id: $root_id\n"
incarnation=${incarnations[other_service]}
wait_for_error "table is missing or describes another table"
show_objects
sql "SELECT count() FROM system.zookeeper WHERE path IN ('$path/interrupted', '$path/recovered', '$path/other_service') AND name = 'log' AND numChildren > 0"
write_object table "$table_object"
wait_for_error "Injected failure before the nodes"
show_objects
sql "SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup"
wait
sql "DROP TABLE neighbour SYNC"
for name in interrupted recovered other_service; do
    incarnation=${incarnations[$name]}
    wait_until_gone
    show_objects
done
sql "SELECT count() FROM system.zookeeper WHERE path = '$path'"
