#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `DETACH` and `ATTACH` copy nothing: the new record uses the objects of the old part. So they have to stay when the old part is cleaned,
# and they have to go after `DROP DETACHED`.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --allow_drop_detached 1 --alter_partition_verbose_result 1 --select_sequential_consistency 1 -q "$1" 2>&1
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

function expect()
{
    sql "$2" | grep -o -m1 "$1" || echo "no $1: $2"
}

# The numbers from 5 on belong to the parts that `ATTACH` has made. They can be higher by one: if a cleaner removes an old void range between the
# block number of `DROP PARTITION` and its commit, the commit is refused, and the second try takes another number.
function show_attached()
{
    cut -f 1-4 | sed -E 's/_([5-9]|[0-9]{2,})_\1_/_N_N_/g'
}

# Reads the objects themselves, not the filesystem cache.
function show()
{
    sql "SYSTEM SYNC REPLICA $1_1"
    sql "SELECT p, count(), sum(k), sum(length(v)), uniqExact(_part), countIf(_block_number != toUInt64(splitByChar('_', _part)[2]))
        FROM $1_2 GROUP BY p ORDER BY p SETTINGS enable_filesystem_cache = 0"
    sql "SELECT p, count() FROM $1_1 GROUP BY p ORDER BY p SETTINGS enable_filesystem_cache = 0, optimize_use_projections = 1, force_optimize_projection = 1"
    sql "SELECT 'detached', partition_id, name, reason, min_block_number, max_block_number, level, bytes_on_disk > 0,
            modification_time BETWEEN now() - 300 AND now() + 1, path
        FROM system.detached_parts WHERE database = currentDatabase() AND table = '$1_1' ORDER BY name"
}

# How many objects of the part $2 of the table $1 were deleted.
function show_deleted()
{
    sql "SYSTEM FLUSH LOGS blob_storage_log"
    sql "SELECT uniqExact(remote_path) FROM system.blob_storage_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND event_type = 'Delete' AND error = ''
            AND position(remote_path, '/$1/') > 0 AND position(remote_path, '/$2/') > 0"
}

for storage in packed full; do
    echo "=== $storage"
    path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$storage"
    [[ $storage == packed ]] && min_bytes='1T' || min_bytes=0
    for i in 1 2; do
        sql "CREATE TABLE ${storage}_$i (p UInt8, k UInt64, v String, PROJECTION c (SELECT p, count() GROUP BY p))
            ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
            SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '$min_bytes', min_rows_for_full_part_storage = 0,
                min_bytes_for_wide_part = 0, enable_block_number_column = 1, enable_block_offset_column = 1,
                cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
                shared_merge_tree_dropped_parts_lifetime = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    done
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
    sql "INSERT INTO ${storage}_1 SELECT 1, number, repeat('a', 10) FROM numbers(10)"
    sql "INSERT INTO ${storage}_1 SELECT 1, number + 100, repeat('b', 10) FROM numbers(10)"
    sql "OPTIMIZE TABLE ${storage}_1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
    sql "INSERT INTO ${storage}_1 SELECT 1, 1000, 'c'"
    sql "INSERT INTO ${storage}_1 SELECT 2, 2000, 'd'"
    original=$(sql "SELECT replaceOne(extract(value, 'uid: ([0-9a-z-]+)'), '-', '/') FROM system.zookeeper WHERE path = '$path/parts' AND name = '1_0_1_1'")

    echo "-- detach a partition"
    sql "ALTER TABLE ${storage}_1 DETACH PARTITION 1"
    show $storage

    echo "-- its rows are not in the table, so an insert of the same rows is not a duplicate"
    sql "INSERT INTO ${storage}_2 SELECT 1, 1000, 'c'"
    show $storage

    echo "-- another replica reads the detached parts when it joins"
    sql "DETACH TABLE ${storage}_1"
    sql "ATTACH TABLE ${storage}_1"
    sql "ALTER TABLE ${storage}_1 DROP PARTITION 1"
    show $storage

    echo "-- the old records are cleaned, but the objects stay"
    wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: detach%'"
    show_deleted "$incarnation" "$original"

    echo "-- attach a part, then the rest"
    sql "ALTER TABLE ${storage}_2 ATTACH PART '1_0_1_1' FORMAT TSV" | show_attached
    sql "ALTER TABLE ${storage}_2 ATTACH PARTITION ALL FORMAT TSV" | show_attached
    show $storage
    sql "CHECK TABLE ${storage}_1 SETTINGS check_query_single_value_result = 1"

    echo "-- the next owner of the same objects"
    sql "ALTER TABLE ${storage}_1 DETACH PART '$(sql "SELECT DISTINCT _part FROM ${storage}_1 WHERE p = 1 AND k = 0")'"
    sql "ALTER TABLE ${storage}_1 ATTACH PARTITION 1 FORMAT TSV" | show_attached
    show $storage

    echo "-- a merge rewrites the rows, and the objects of the original part go with the last part that used them"
    sql "OPTIMIZE TABLE ${storage}_2 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
    show $storage
    wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/retired'"
    wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%remove%'"
    [[ $(show_deleted "$incarnation" "$original") -gt 0 ]] && echo "deleted"

    echo "-- drop detached parts by name, by pattern and by partition"
    for i in 0 1 2 3; do sql "INSERT INTO ${storage}_1 SELECT 3, $i, 'e'"; done
    sql "ALTER TABLE ${storage}_1 DETACH PARTITION 3"
    sql "ALTER TABLE ${storage}_2 DROP DETACHED PART '3_0_0_0'"
    sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = '${storage}_2' ORDER BY name"
    sql "ALTER TABLE ${storage}_2 DROP DETACHED PART LIKE '3_1%'"
    sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = '${storage}_2' ORDER BY name"
    sql "ALTER TABLE ${storage}_2 DROP DETACHED PARTITION 3"
    sql "ALTER TABLE ${storage}_2 DROP DETACHED PARTITION ALL"
    show $storage

    echo "-- nothing there"
    entries=$(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: detach%'")
    sql "ALTER TABLE ${storage}_1 DETACH PARTITION 7"
    sql "ALTER TABLE ${storage}_1 ATTACH PARTITION 7"
    [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: detach%'") -le $entries ]] && echo "no entry"
    expect BAD_DATA_PART_NAME "ALTER TABLE ${storage}_1 ATTACH PART '7_0_0_0'"
    expect BAD_DATA_PART_NAME "ALTER TABLE ${storage}_1 DROP DETACHED PART '7_0_0_0'"
    expect NO_SUCH_DATA_PART "ALTER TABLE ${storage}_1 DETACH PART '7_0_0_0'"

    # For the audit after the test: a detached part, and an attached one.
    sql "INSERT INTO ${storage}_1 SELECT 4, 4, 'f'"
    sql "INSERT INTO ${storage}_1 SELECT 4, 5, 'g'"
    sql "ALTER TABLE ${storage}_1 DETACH PARTITION 4"
    sql "ALTER TABLE ${storage}_1 ATTACH PART '4_0_0_0'" > /dev/null
done
