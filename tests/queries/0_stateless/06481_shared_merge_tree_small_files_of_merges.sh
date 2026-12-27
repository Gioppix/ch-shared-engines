#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A merge writes the files that are read to open its part into the log entry, like an insert. So the other replicas open the part
# without a request to object storage. A part with full storage has a manifest instead, which lists its files. The marks of the first
# column are not in it, and a wide part reads them for its index granularity. So it needs one request, and two without the manifest.
# The tables are not dropped at the end: the merge gate checks the objects after the test.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    # Nobody has read the new objects before the other replica opens the part, so they are not in the cache.
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 -q "$1"
}

# There is no column of numbers, because debug builds read those back after they have written them (`validateColumnOfFixedSize`), and
# then their marks are in the cache.
# Settings that change the files of a part, or when they are read, are fixed, because the test runner randomizes them.
function merge()
{
    local table=$1 settings=$2
    for i in 1 2; do
        sql "CREATE TABLE ${table}$i (k String, s String)
            ENGINE = SharedMergeTree('$path/$table', '$i') ORDER BY k
            SETTINGS storage_policy = 's3_cache', min_rows_for_full_part_storage = 0, min_rows_for_wide_part = 0,
                max_bytes_to_buffer_for_packed_part = 0, primary_key_lazy_load = 1, columns_and_secondary_indices_sizes_lazy_calculation = 1,
                prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0,
                cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000,
                shared_merge_tree_disable_merges_and_mutations_assignment = 1, $settings"
    done
    sql "INSERT INTO ${table}1 SELECT toString(number), toString(number) FROM numbers(500)"
    sql "INSERT INTO ${table}1 SELECT toString(number), toString(number) FROM numbers(500, 500)"
    sql "OPTIMIZE TABLE ${table}1 SETTINGS optimize_throw_if_noop = 1"
    sql "SYSTEM SYNC REPLICA ${table}2"
    sql "SELECT count(), sum(toUInt64(k)), sum(length(s)) FROM ${table}2"
}

packed="min_bytes_for_full_part_storage = '1T'"
full="min_bytes_for_full_part_storage = 0"
merge compact "$packed, min_bytes_for_wide_part = '1T'"
merge wide "$packed, min_bytes_for_wide_part = 0"
merge full "$full, min_bytes_for_wide_part = 0"
merge disabled "$packed, min_bytes_for_wide_part = '1T', shared_merge_tree_max_bytes_of_small_files_in_log = 0"
merge disabled_full "$full, min_bytes_for_wide_part = 0, shared_merge_tree_max_bytes_of_small_files_in_log = 0"

echo "-- type and storage of the part, small files in the entry of the merge, requests of the other replica to open the part"
sql "SYSTEM FLUSH LOGS part_log"
for table in compact wide full disabled disabled_full; do
    sql "
        WITH (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '${table}2' AND active) AS merged
        SELECT '$table', any(part_type),
            (SELECT part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = '${table}2' AND active),
            (SELECT countIf(value LIKE '%type: merge%' AND value LIKE '%\nsmall files: %') FROM system.zookeeper WHERE path = '$path/$table/log'),
            count(), sum(ProfileEvents['S3GetObject'])
        FROM system.part_log
        WHERE database = currentDatabase() AND table = '${table}2' AND event_type = 'DownloadPart' AND part_name = merged"
done
