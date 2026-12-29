#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: many statements for four kinds of parts

# Otherwise the output of a statement has the warnings of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part of another engine can have a skip index, a projection or statistics that are older than the column with this name. Nothing in the
# part shows it, so `ATTACH PARTITION FROM` and `REPLACE PARTITION` leave them out. Parts of another `SharedMergeTree` keep them.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

long_name=$(printf 'n%.0s' {1..150})
# A column with the prefix of the files of skip indexes, and an index whose file name is replaced by a hash.
columns="p UInt8, k UInt64, v String, skp_idx_v UInt64,
    INDEX b v TYPE bloom_filter GRANULARITY 1, INDEX m k TYPE minmax GRANULARITY 1, INDEX t v TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX $long_name k TYPE set(0) GRANULARITY 1, PROJECTION c (SELECT v, count() GROUP BY v)"

function show()
{
    # `system.parts` has the part of another replica only when it is open. A query that reads the data waits for that.
    sql "SELECT * FROM $1 FORMAT Null"
    sql "SELECT '$1', name, rows, part_type, part_storage_type, secondary_indices_compressed_bytes > 0 AS indexes,
            (SELECT count() FROM system.projection_parts AS pp WHERE pp.database = parts.database AND pp.table = parts.table
                AND pp.parent_name = parts.name AND pp.active) AS projections
        FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active AND rows > 0 ORDER BY name"
    sql "SELECT '$1', countIf(notEmpty(statistics)) > 0 AS statistics FROM system.parts_columns
        WHERE database = currentDatabase() AND table = '$1' AND active"
}

for storage in packed full; do
    for min_bytes_for_wide in 0 1T; do
        name="${storage}_${min_bytes_for_wide}"
        echo "=== $storage, min_bytes_for_wide_part = $min_bytes_for_wide"
        path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$name"
        [[ $storage == packed ]] && min_bytes='1T' || min_bytes=0
        settings="min_bytes_for_full_part_storage = '$min_bytes', min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = '$min_bytes_for_wide',
            min_rows_for_wide_part = 0, replace_long_file_name_to_hash = 1, max_file_name_length = 127, packed_skip_index_max_bytes = 0,
            auto_statistics_types = 'basic, uniq_v2'"
        shared="$settings, storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
        sql "CREATE TABLE ${name}_local ($columns) ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS $settings"
        sql "CREATE TABLE ${name}_shared ($columns) ENGINE = SharedMergeTree('${path}_other', '1') PARTITION BY p ORDER BY k SETTINGS $shared"
        for i in 1 2; do
            sql "CREATE TABLE ${name}_$i ($columns) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k SETTINGS $shared"
        done
        for source in local shared; do
            sql "INSERT INTO ${name}_$source SELECT 1, number, 'word' || number % 10, number * 7 FROM numbers(1000) SETTINGS materialize_statistics_on_insert = 1"
            show ${name}_$source
        done

        echo "-- attach from both"
        sql "ALTER TABLE ${name}_1 ATTACH PARTITION 1 FROM ${name}_local"
        sql "ALTER TABLE ${name}_1 ATTACH PARTITION 1 FROM ${name}_shared"
        for i in 1 2; do
            show ${name}_$i
            sql "SELECT count(), sum(skp_idx_v), countIf(v = 'word3') FROM ${name}_$i"
            sql "SELECT count() FROM ${name}_$i WHERE v = 'word3' AND k < 500"
            sql "SELECT v, count() FROM ${name}_$i GROUP BY v ORDER BY v LIMIT 1"
            sql "CHECK TABLE ${name}_$i SETTINGS check_query_single_value_result = 1"
        done
        echo "-- replace"
        echo "$(sql "ALTER TABLE ${name}_2 REPLACE PARTITION 1 FROM ${name}_local SETTINGS send_logs_level = 'warning'" |
            grep -c "without their projections") warning"
        show ${name}_1
        sql "SELECT count(), sum(skp_idx_v), countIf(v = 'word3') FROM ${name}_1"
        echo "-- a merge builds the indexes and statistics again, and the projection only with a setting"
        sql "OPTIMIZE TABLE ${name}_1 PARTITION 1 FINAL"
        show ${name}_2
        sql "ALTER TABLE ${name}_1 MODIFY SETTING materialize_projections_on_merge = 1"
        sql "OPTIMIZE TABLE ${name}_1 PARTITION 1 FINAL"
        show ${name}_2
        # Parts with and without the projection are never merged with each other.
        echo "-- now it can be merged with new parts"
        sql "INSERT INTO ${name}_1 SELECT 1, number, 'word' || number % 10, number * 7 FROM numbers(1000, 10)"
        sql "OPTIMIZE TABLE ${name}_1 PARTITION 1 FINAL SETTINGS optimize_throw_if_noop = 1"
        show ${name}_2
        sql "SELECT count(), sum(skp_idx_v), countIf(v = 'word3') FROM ${name}_2"
        sql "SELECT v, count() FROM ${name}_2 GROUP BY v ORDER BY v LIMIT 1 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1"
        # The audit after the tests knows only `SharedMergeTree`.
        sql "DROP TABLE ${name}_local SYNC"
    done
done
