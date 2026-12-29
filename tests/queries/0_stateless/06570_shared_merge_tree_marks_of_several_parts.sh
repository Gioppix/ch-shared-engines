#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With several parts, threads load the primary indexes. The marks are requested before that, so that they never wait for one of them. Each
# table is read once, because then its indexes and marks are in memory.

queries=""
for table in t{0..9}; do
    queries+="CREATE TABLE $table (k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, prewarm_mark_cache = 0,
            use_primary_key_cache = 0, index_granularity = 100, enable_block_number_column = 0, enable_block_offset_column = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1, auto_statistics_types = '';
        INSERT INTO $table SELECT number, number, toString(number) FROM numbers(1000);
        INSERT INTO $table SELECT number + 5000, number, toString(number) FROM numbers(1000);
        SYSTEM UNLOAD PRIMARY KEY $table;
        SELECT * FROM $table WHERE k = 555 SETTINGS log_comment = 'one of two parts';"
done

$CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 --enable_parallel_replicas 0 \
    --use_query_condition_cache 0 --load_primary_index_asynchronously 1 --load_marks_asynchronously 1 --log_queries 1 --max_threads 4 -q "
    $queries
    SYSTEM FLUSH LOGS query_log;
    -- The part with the row has four files with marks. Those of the other part are loaded in vain, because it is not known in time that its
    -- primary index excludes it. So more than four files show that the marks were requested first.
    SELECT count(), countIf(ProfileEvents['LoadedMarksFiles'] + ProfileEvents['LoadingMarksTasksCanceled'] > 4)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = 'one of two parts'"
