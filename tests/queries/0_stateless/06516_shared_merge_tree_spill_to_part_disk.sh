#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-distributed-cache
# no-fasttest: needs S3
# no-parallel: a failpoint
# no-distributed-cache: the temporary storage is the distributed cache, which the spiller does not use

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT serialization_spill_fail_part_disk"' EXIT

# A merge of JSON columns spills buffered data to the disk of the part, into a directory of the table that belongs to no part. These objects
# have to be gone afterwards, also after a failure. An insert has only one block for each part, and that is never spilled.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

rows="SELECT number, concat('{\"a\":', toString(number), ',\"b\":\"', repeat('b', number % 11), '\",\"c\":', toString(range(number % 5)), '}')"

sql "CREATE TABLE expected (x UInt64, json JSON(a UInt64, b String, c Array(UInt8))) ENGINE = Memory"
sql "INSERT INTO expected $rows FROM numbers(100)"

# Every object belongs to a live part, as soon as the ones of merged parts are deleted.
function check_objects()
{
    local found known
    for _ in {1..600}; do
        found=$(sql "SELECT count() FROM s3('$location', 'clickhouse', 'clickhouse', 'One') WHERE _path NOT LIKE '%/recovery/%'")
        known=$(sql "SELECT sum(toUInt64(extract(value, 'own blobs: ([0-9]+)'))) FROM system.zookeeper WHERE path = '$root/parts'")
        [[ "$found" == "$known" && "$found" -gt 0 ]] && return
        sleep 0.1
    done
    echo "$found objects, and $known of them belong to parts"
}

function check_data()
{
    sql "SELECT (SELECT arraySort(groupArray((x, toString(json)))) FROM $table) = (SELECT arraySort(groupArray((x, toString(json)))) FROM expected),
        (SELECT arraySort(groupArray((x, json.c))) FROM $table) = (SELECT arraySort(groupArray((x, json.c))) FROM expected)"
    sql "CHECK TABLE $table SETTINGS check_query_single_value_result = 1"
}

function run()
{
    local table=$1 settings=$2 root location from
    root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table"

    sql "CREATE TABLE $table (x UInt64, json JSON(SHARED a UInt64, SHARED b String, SHARED c Array(UInt8)))
        ENGINE = SharedMergeTree('$root', '1') ORDER BY x
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            min_level_for_full_part_storage = 0, old_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
            index_granularity = 3, index_granularity_bytes = 10485760, merge_max_block_size = 5, $settings,
            object_typed_shared_data_serialization_version = 'v2', serialization_spill_max_bytes_to_buffer = 1,
            serialization_spill_to_part_disk_only = 1"

    location=$(sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'), '/', extract(value, 'prefix: ([^\n]*)'), '/*/', name, '/**')
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
            AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$root' AND name LIKE 'table-%') FORMAT TSV")
    location=$(sed -E 's|([^:])/+|\1/|g' <<< "$location")

    for from in 0 50; do
        sql "INSERT INTO $table $rows FROM numbers($from, 50)"
    done
    check_data
    check_objects

    sql "SYSTEM ENABLE FAILPOINT serialization_spill_fail_part_disk"
    sql "OPTIMIZE TABLE $table FINAL SETTINGS optimize_throw_if_noop = 1" | grep -oF "Injected failure of a write to the part's disk" | head -n 1
    sql "SYSTEM DISABLE FAILPOINT serialization_spill_fail_part_disk"
    check_data
    check_objects

    sql "OPTIMIZE TABLE $table FINAL SETTINGS optimize_throw_if_noop = 1"
    check_data
    check_objects

    sql "SYSTEM FLUSH LOGS part_log"
    sql "SELECT count(), any(merge_algorithm), min(ProfileEvents['SerializationSpilledToPartDisk']) > 0
        FROM system.part_log WHERE database = currentDatabase() AND table = '$table' AND error = 0 AND event_type = 'MergeParts'
            AND event_time >= now() - INTERVAL 10 MINUTE"
    sql "SELECT count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = '$table' AND active"
}

echo "-- horizontal merge"
run horizontal "enable_vertical_merge_algorithm = 0"
echo "-- vertical merge"
run vertical "enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1"
