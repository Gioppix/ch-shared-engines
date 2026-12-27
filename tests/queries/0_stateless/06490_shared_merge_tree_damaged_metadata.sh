#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The files that are read to open a part are not compressed and have no checksums of their own. So the record of the part in Keeper
# has a hash of them. If the object is damaged, the query fails with an error that says so. If only the copy in the filesystem cache
# is damaged, the object is read again and the query works.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 \
        --optimize_trivial_count_query 1 --optimize_use_implicit_projections 1 -q "$1" 2>&1
}

function expect()
{
    local error=$1 output
    output=$(sql "$2")
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    sql "CREATE TABLE $1$2 (k UInt64, s String, PROJECTION p (SELECT s, count() GROUP BY s))
        ENGINE = SharedMergeTree('$path/$1', '$2') ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_max_bytes_of_small_files_in_log = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_rows_for_full_part_storage = 0, $settings"
}

# The first replica never opens the part, because it has written it. The byte at the position is changed before the second one is
# created, so the second one finds no good copy in the cache.
function damage()
{
    local table=$1 field=$2 position=$3 settings=$4
    create "$table" 1
    sql "INSERT INTO ${table}1 SELECT number, toString(number % 10) FROM numbers(1000)"

    local incarnation key bucket prefix object data
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$table' AND name LIKE 'table-%'")
    key=$(sql "SELECT extract(value, '\n$field') FROM system.zookeeper WHERE path = '$path/$table/parts'")
    bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'))
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
    prefix=$(sql "SELECT extract(value, 'prefix: ([^\n]*)') FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
    object="s3('$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket/$prefix/$key")', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')"
    data=$(sql "SELECT base64Encode(data) FROM $object")

    sql "INSERT INTO FUNCTION $object
        WITH base64Decode('$data') AS data
        SELECT concat(substring(data, 1, $position), char(bitXor(ascii(substring(data, $position + 1, 1)), 1)), substring(data, $position + 2))
        SETTINGS s3_truncate_on_insert = 1"
    create "$table" 2
    expect CORRUPTED_DATA "SELECT count() FROM ${table}2"

    sql "INSERT INTO FUNCTION $object SELECT base64Decode('$data') SETTINGS s3_truncate_on_insert = 1"
    wait_for "SELECT count() = 1000 FROM ${table}2"

    # The key of the cache is the hash of the path in the bucket.
    local cached="FROM system.filesystem_cache WHERE cache_name = 's3_cache' AND key = lower(hex(reverse(sipHash128('$(sed -E 's|/+|/|g' <<< "$prefix/$key")'))))"
    sql "DETACH TABLE ${table}2"
    for file in $(sql "SELECT cache_path $cached AND file_segment_range_begin <= $position"); do
        printf '\xff' | dd of="$file" bs=1 seek="$position" conv=notrunc status=none
    done
    sql "ATTACH TABLE ${table}2"
    sql "SELECT '$table', count() FROM ${table}2"
    # Another read can have put a good copy into the cache since then, so the byte itself counts.
    local damaged=0
    for file in $(sql "SELECT cache_path $cached AND file_segment_range_begin <= $position"); do
        [[ $(od -An -tx1 -j "$position" -N 1 "$file" 2>/dev/null) == " ff" ]] && damaged=$((damaged + 1))
    done
    printf 'damaged copies in the cache\t%s\n' "$damaged"
    sql "SELECT count(), sum(k), uniqExact(s) FROM ${table}2"
    sql "SELECT count() FROM mergeTreeProjection(currentDatabase(), ${table}2, p)"
}

packed="min_bytes_for_full_part_storage = '1T'"
damage packed 'blob: ([^\t]*)\t[0-9]+\tdata.packed' 20 "$packed"
damage projection 'blob: ([^\t]*)\t[0-9]+\tp.proj/data.packed' 20 "$packed"
damage full 'manifest: ([^\t]*)' 200 "min_bytes_for_full_part_storage = 0"
