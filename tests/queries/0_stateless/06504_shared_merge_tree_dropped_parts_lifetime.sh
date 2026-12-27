#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The objects of merged parts are deleted after `old_parts_lifetime`, but the ones of a dropped partition stay for
# `shared_merge_tree_dropped_parts_lifetime`. The smallest value of all replicas counts.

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

function show_deleted()
{
    sql "SYSTEM FLUSH LOGS blob_storage_log"
    for uids in "$merged" "$dropped"; do
        sql "WITH arrayMap(uid -> concat('/', replaceOne(uid, '-', '/'), '/'), $uids) AS uids
            SELECT uniqExact(remote_path) FROM system.blob_storage_log
            WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND event_type = 'Delete' AND error = ''
                AND position(remote_path, '/$incarnation/') > 0 AND arrayExists(uid -> position(remote_path, uid) > 0, uids)"
    done
}

function uids()
{
    sql "SELECT groupArray(extract(value, 'uid: ([0-9a-z-]+)')) FROM system.zookeeper WHERE path = '$path/parts' AND name LIKE '$1\\_%'"
}

settings="storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
    cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
    shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "CREATE TABLE r1 (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
for i in 1 2 3; do sql "INSERT INTO r1 SELECT number % 2, number + 100 * $i FROM numbers(10)"; done
dropped=$(uids 0)
merged=$(uids 1)

sql "ALTER TABLE r1 DROP PARTITION 0"
sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"

echo "-- only the sources of the merge are deleted, and the entry of the statement stays"
wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 AND countIf(value LIKE '%type: drop%') = 1 FROM system.zookeeper WHERE path = '$path/log'"
show_deleted

echo "-- a replica with another value has joined"
sql "CREATE TABLE r2 (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '2') PARTITION BY p ORDER BY k
    SETTINGS $settings, shared_merge_tree_dropped_parts_lifetime = 0"
wait_for "SELECT countIf(value LIKE '%type: drop%') = 0 FROM system.zookeeper WHERE path = '$path/log'"
show_deleted
for i in 1 2; do sql "SELECT count(), sum(k) FROM r$i SETTINGS enable_filesystem_cache = 0"; done
