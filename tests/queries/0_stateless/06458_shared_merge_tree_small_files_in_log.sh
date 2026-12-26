#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An insert writes the files that are read to open its part into the log entry. So the other replicas open the part without a
# request to object storage. Otherwise they need one, and one more for each projection, which has an archive of its own.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1"
}

# Settings that change the files of a part, or when they are read, are fixed, because the test runner randomizes them.
function check()
{
    local table=$1 settings=$2 projection=$3
    for replica in 1 2; do
        sql "CREATE TABLE ${table}$replica (k UInt64, s String $projection)
            ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table', '$replica') ORDER BY k
            SETTINGS storage_policy = 's3_no_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
                min_rows_for_wide_part = 0, primary_key_lazy_load = 1, columns_and_secondary_indices_sizes_lazy_calculation = 1,
                prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0, $settings"
    done
    sql "INSERT INTO ${table}1 SELECT number, toString(number) FROM numbers(1000)"
    sql "SYSTEM SYNC REPLICA ${table}2"
    sql "SELECT count(), sum(k), sum(length(s)) FROM ${table}2"
}

compact="min_bytes_for_wide_part = '1T', max_bytes_to_buffer_for_packed_part = 0"
check compact "$compact"
check wide "min_bytes_for_wide_part = 0, max_bytes_to_buffer_for_packed_part = 0"
check projection "$compact" ", PROJECTION p (SELECT s, count() GROUP BY s)"
check too_long "$compact, shared_merge_tree_max_bytes_of_small_files_in_log = 100"
check disabled "$compact, shared_merge_tree_max_bytes_of_small_files_in_log = 0"
# The small files are in a temporary file when the archive is written.
check spilled "min_bytes_for_wide_part = '1T', max_bytes_to_buffer_for_packed_part = 1"

echo "-- a replica that starts again reads the parts from their records, which have no small files"
sql "DETACH TABLE compact2"
sql "ATTACH TABLE compact2"
sql "SELECT count(), sum(k) FROM compact2"

echo "-- type of the part, whether its files are in the log, and the requests of each time it was opened"
sql "SYSTEM FLUSH LOGS part_log"
sql "
    SELECT substring(table, 1, length(table) - 1) AS name, any(part_type),
        (SELECT countIf(value LIKE '%\nsmall files: %') FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/' || name || '/log'),
        groupArray(ProfileEvents['S3GetObject'])
    FROM (SELECT * FROM system.part_log WHERE database = currentDatabase() AND event_type = 'DownloadPart' ORDER BY event_time_microseconds)
    GROUP BY table ORDER BY table"
