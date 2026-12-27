#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An insert writes the files that are read to open its part into the log entry. So the other replicas open the part without a
# request to object storage. Otherwise they need one, and one more for each projection, which has an archive of its own.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    # Nobody has read the new objects before the other replicas open them, so they are not in the cache.
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 -q "$1"
}

# Settings that change the files of a part, or when they are read, are fixed, because the test runner randomizes them.
function create()
{
    local table=$1 replica=$2 settings=$3 projection=$4
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE ${table}$replica (k UInt64, s String $projection)
        ENGINE = SharedMergeTree('$path/$table', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            min_rows_for_wide_part = 0, primary_key_lazy_load = 1, columns_and_secondary_indices_sizes_lazy_calculation = 1,
            prewarm_mark_cache = 0, prewarm_primary_key_cache = 0, use_primary_key_cache = 0, $settings"
}

function insert()
{
    local table=$1 settings=$2 projection=$3 rows=${4:-1000}
    create "$table" 1 "$settings" "$projection"
    create "$table" 2 "$settings" "$projection"
    sql "INSERT INTO ${table}1 SELECT number, toString(number) FROM numbers($rows) SETTINGS max_block_size = 65536, max_insert_block_size = 65536"
    sql "SYSTEM SYNC REPLICA ${table}2"
}

function check_rows()
{
    sql "SELECT count(), sum(k), sum(length(s)) FROM $1"
}

compact="min_bytes_for_wide_part = '1T', max_bytes_to_buffer_for_packed_part = 0"
insert compact "$compact"
# It reads the parts from their records, which have no small files. Before the first query, because of the cache.
create compact 3 "$compact"
check_rows compact2
check_rows compact3

insert wide "min_bytes_for_wide_part = 0, max_bytes_to_buffer_for_packed_part = 0"
check_rows wide2
insert projection "$compact" ", PROJECTION p (SELECT s, count() GROUP BY s)"
check_rows projection2
insert too_long "$compact, shared_merge_tree_max_bytes_of_small_files_in_log = 100"
check_rows too_long2
insert disabled "$compact, shared_merge_tree_max_bytes_of_small_files_in_log = 0"
check_rows disabled2
# One mark for each row makes at least 40 bytes of them, which belong to the small files. An entry has at most 256 KiB, whatever is set.
one_mark_per_row="$compact, index_granularity = 1, compress_marks = 0, shared_merge_tree_max_bytes_of_small_files_in_log = '1T'"
insert raised "$one_mark_per_row"
check_rows raised2
insert limited "$one_mark_per_row" "" 10000
check_rows limited2
# The small files are in a temporary file when the archive is written.
insert spilled "min_bytes_for_wide_part = '1T', max_bytes_to_buffer_for_packed_part = 1"
check_rows spilled2

echo "-- type of the part, entries with small files, requests to open the part"
sql "SYSTEM FLUSH LOGS part_log"
for replica in compact2 compact3 wide2 projection2 too_long2 disabled2 raised2 limited2 spilled2; do
    sql "
        SELECT '$replica', any(part_type),
            (SELECT countIf(value LIKE '%\nsmall files: %') FROM system.zookeeper WHERE path = '$path/${replica%?}/log'),
            groupArray(ProfileEvents['S3GetObject'])
        FROM system.part_log WHERE database = currentDatabase() AND table = '$replica' AND event_type = 'DownloadPart'"
done
