#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: many statements for two kinds of storage

# Otherwise the output of a statement has the warnings of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ATTACH PARTITION FROM` and `REPLACE PARTITION` copy the objects of the other table. One commit adds all new parts and removes the old ones.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function expect()
{
    sql "$2" | grep -o -m1 "$1" || echo "no $1: $2"
}

# Reads the objects themselves, not the filesystem cache.
function show()
{
    for i in 1 2; do
        sql "SELECT 'replica $i', p, count(), sum(k), sum(length(v)), uniqExact(_part) FROM ${1}_$i GROUP BY p ORDER BY p SETTINGS enable_filesystem_cache = 0"
    done
}

function count_entries()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: replace%'"
}

for storage in packed full; do
    echo "=== $storage"
    path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$storage"
    [[ $storage == packed ]] && min_bytes='1T' || min_bytes=0
    columns="p UInt8, k UInt64, v String, PROJECTION c (SELECT p, count() GROUP BY p)"
    common="PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '$min_bytes', min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0"
    # The cleaner must not remove the entries that the test counts.
    shared="$common, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    for i in 1 2; do
        sql "CREATE TABLE ${storage}_$i ($columns) ENGINE = SharedMergeTree('$path', '$i') $shared"
    done
    sql "CREATE TABLE ${storage}_shared ($columns) ENGINE = SharedMergeTree('${path}_other', '1') $shared"
    sql "CREATE TABLE ${storage}_local ($columns) ENGINE = MergeTree ${common/s3_cache/default}, enable_block_number_column = 1, enable_block_offset_column = 1"
    sql "CREATE TABLE ${storage}_replacing ($columns) ENGINE = ReplacingMergeTree $common, deduplicate_merge_projection_mode = 'rebuild'"
    # The source has a higher version of its metadata than the target. The number means nothing there.
    sql "ALTER TABLE ${storage}_local ADD COLUMN x UInt8"
    sql "ALTER TABLE ${storage}_local DROP COLUMN x"
    for source in shared local replacing; do
        sql "SYSTEM STOP MERGES ${storage}_$source"
        sql "INSERT INTO ${storage}_$source SELECT 1, number, repeat('$source', 10) FROM numbers(100)"
        sql "INSERT INTO ${storage}_$source SELECT 1, number + 100, 'x' FROM numbers(100)"
        sql "INSERT INTO ${storage}_$source SELECT 2, 7, 'y'"
    done
    # Rewrites the archives of the packed parts in alphabetical order. They begin with `_block_number` then, not with the metadata.
    sql "ALTER TABLE ${storage}_local REPLACE PARTITION 1 FROM ${storage}_local"
    sql "SYSTEM START MERGES ${storage}_replacing"
    sql "OPTIMIZE TABLE ${storage}_replacing PARTITION 1 FINAL"

    echo "-- attach from each kind of table"
    for source in shared local replacing; do
        sql "ALTER TABLE ${storage}_1 ATTACH PARTITION 1 FROM ${storage}_$source"
    done
    show $storage
    echo "-- the version is the one of this table, and a part that was merged by other rules counts as not merged"
    sql "SELECT name, extract(value, 'metadata version: ([0-9]+)'), extract(value, 'storage: ([a-z]+)')
        FROM system.zookeeper WHERE path = '$path/parts' ORDER BY toUInt64(splitByChar('_', name)[2])"
    sql "SELECT p, count() FROM ${storage}_2 GROUP BY p ORDER BY p SETTINGS optimize_use_projections = 1, force_optimize_projection = 1"

    echo "-- the source can go"
    sql "ALTER TABLE ${storage}_shared DROP PARTITION 1"
    sql "TRUNCATE TABLE ${storage}_local"
    show $storage
    sql "CHECK TABLE ${storage}_2 SETTINGS check_query_single_value_result = 1"

    echo "-- replace: the old parts go and the new ones come with one entry"
    sql "INSERT INTO ${storage}_1 SELECT 2, 1, 'old'"
    sql "INSERT INTO ${storage}_1 SELECT 2, 2, 'old'"
    before=$(count_entries)
    sql "ALTER TABLE ${storage}_2 REPLACE PARTITION 2 FROM ${storage}_replacing"
    show $storage
    echo "$(($(count_entries) - before)) entry"
    echo "-- the replaced rows can be inserted again"
    sql "INSERT INTO ${storage}_1 SELECT 2, 1, 'old'"
    show $storage

    echo "-- a partition of the same table, also in place of itself"
    sql "ALTER TABLE ${storage}_1 ATTACH PARTITION 2 FROM ${storage}_1"
    sql "ALTER TABLE ${storage}_1 REPLACE PARTITION 2 FROM ${storage}_1"
    show $storage

    echo "-- a drop of the partition just before the commit"
    sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit"
    sql "ALTER TABLE ${storage}_1 REPLACE PARTITION 2 FROM ${storage}_replacing" &
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE" || echo "timeout"
    # A drop on another replica takes the block numbers away. Then the statement takes new ones and does not copy again.
    sql "ALTER TABLE ${storage}_2 DROP PARTITION 2"
    sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit"
    wait
    show $storage

    echo "-- refused, and nothing has changed"
    before=$(count_entries)
    expect "BAD_ARGUMENTS" "ALTER TABLE ${storage}_1 REPLACE PARTITION 9 FROM ${storage}_replacing"
    expect "SUPPORT_IS_DISABLED\|NOT_IMPLEMENTED" "ALTER TABLE ${storage}_1 REPLACE PARTITION ALL FROM ${storage}_replacing"
    sql "ALTER TABLE ${storage}_1 ATTACH PARTITION 9 FROM ${storage}_replacing"
    sql "CREATE TABLE ${storage}_wrong (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k"
    expect "INCOMPATIBLE_COLUMNS" "ALTER TABLE ${storage}_1 ATTACH PARTITION 1 FROM ${storage}_wrong"
    echo "$(($(count_entries) - before)) entries"
    show $storage

    echo "-- without parts in the source, only if this is allowed"
    sql "ALTER TABLE ${storage}_1 REPLACE PARTITION 1 FROM ${storage}_local SETTINGS allow_replace_partition_from_empty_source = 1"
    show $storage
    # The audit after the tests expects only objects of `SharedMergeTree` in the bucket.
    sql "DROP TABLE ${storage}_replacing SYNC"
done
# `SYNC` does not wait until the objects are deleted, and the audit would find them.
sql "SYSTEM WAIT BLOBS CLEANUP 's3_cache'"
