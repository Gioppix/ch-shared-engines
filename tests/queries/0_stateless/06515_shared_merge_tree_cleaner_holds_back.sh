#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two settings hold back the deletion of merged parts. `old_parts_lifetime` holds back each entry of the log until it is old enough.
# `shared_merge_tree_max_deleted_objects_per_hour` holds back the next entry as soon as this replica has deleted so many objects.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
declare -A brake=([young]="old_parts_lifetime = 1000000" [many]="old_parts_lifetime = 0, shared_merge_tree_max_deleted_objects_per_hour = 1")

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

function create()
{
    sql "CREATE TABLE $1_$2 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '$2') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, max_cleanup_delay_period = 1,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1, $3"
}

function show()
{
    sql "SYSTEM FLUSH LOGS blob_storage_log"
    for table in young many; do
        incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$table' AND name LIKE 'table-%'")
        merges=$(sql "SELECT countIf(value LIKE '%type: merge%') FROM system.zookeeper WHERE path = '$path/$table/log'")
        # Without the objects of the recovery, which are replaced all the time.
        objects=$(sql "SELECT uniqExact(remote_path) FROM system.blob_storage_log
            WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND event_type = 'Delete' AND error = ''
                AND position(remote_path, '/$incarnation/') > 0 AND position(remote_path, '/recovery/') = 0")
        echo "$table: $merges merges in the log, $objects objects deleted"
    done
}

for table in young many; do
    create $table 1 "${brake[$table]}"
    for k in 1 2 3; do sql "INSERT INTO ${table}_1 VALUES ($k)"; done
    sql "OPTIMIZE TABLE ${table}_1 SETTINGS optimize_throw_if_noop = 1"
    sql "INSERT INTO ${table}_1 VALUES (4)"
    sql "OPTIMIZE TABLE ${table}_1 SETTINGS optimize_throw_if_noop = 1"
done

# An insert behind the merges goes, unless it is the last entry. The second one goes in a later round, so the cleaner has finished
# a round in which it could have deleted the merged parts.
for k in 5 6; do
    declare -A insert=()
    for table in young many; do
        sql "INSERT INTO ${table}_1 VALUES ($k)"
        insert[$table]=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/$table/log'")
        sql "INSERT INTO ${table}_1 VALUES (${k}0)"
    done
    for table in young many; do
        wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/$table/log' AND name = '${insert[$table]}'"
    done
done

echo "-- nothing is old enough, and the first merge has reached the limit"
show

echo "-- a replica without these settings deletes the rest"
for table in young many; do
    create $table 2 "old_parts_lifetime = 0, shared_merge_tree_max_deleted_objects_per_hour = 0"
done
for table in young many; do
    wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 FROM system.zookeeper WHERE path = '$path/$table/log'"
done
show
for table in young many; do
    for replica in 1 2; do sql "SELECT count(), sum(k) FROM ${table}_$replica SETTINGS enable_filesystem_cache = 0"; done
done
