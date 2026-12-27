#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Like `06503_shared_merge_tree_restore_dropped_partition`, but the parts were detached and attached before, one of them twice. A packed
# part has no objects of its own then, and one with full storage only its manifest.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
dir="$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE"
mkdir -p "$dir"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function restore()
{
    "$CUR_DIR"/../../../utils/shared-merge-tree/restore_dropped_parts.py --path "$path" --client "$CLICKHOUSE_CLIENT" --compressor "$CLICKHOUSE_COMPRESSOR" "$@" 2>&1
}

function show()
{
    sql "SELECT count(), sum(k), groupBitXor(sipHash64(p, k, s)) FROM $1 WHERE p = 1"
}

sql "CREATE TABLE t (p UInt8, k UInt64, s String, PROJECTION by_s (SELECT * ORDER BY s)) ENGINE = SharedMergeTree('$path', '1')
    PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 10000, min_rows_for_full_part_storage = 0,
        old_parts_lifetime = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO t SELECT 1, number, toString(number) FROM numbers(10)"
sql "INSERT INTO t SELECT 1, number, repeat(toString(number), 10) FROM numbers(100, 5000)"
sql "INSERT INTO t SELECT 2, number, toString(number) FROM numbers(10)"
sql "SELECT name, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name"
show t
sql "ALTER TABLE t DETACH PARTITION 1"
sql "ALTER TABLE t ATTACH PARTITION 1"
sql "ALTER TABLE t DETACH PARTITION 1"
sql "ALTER TABLE t ATTACH PARTITION 1"
show t
sql "ALTER TABLE t DROP PARTITION 1"
show t

echo "-- the entry of the statement"
restore --list | cut -f 3-
entry=$(restore --list | cut -f 1)

url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%')")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
cat > "$dir/copy.sh" <<EOF
$CLICKHOUSE_CLIENT -q "SELECT * FROM s3('$url\$1', 'clickhouse', 'clickhouse', 'RawBLOB') INTO OUTFILE '\$2' FORMAT RawBLOB"
EOF
restore --entry "$entry" --output "$dir/parts" --copy "bash $dir/copy.sh {key} {file}" | sed "s|$dir/||"

echo "-- the parts in a table of clickhouse-local, and copied back"
function local_sql()
{
    $CLICKHOUSE_LOCAL --path "$dir/local" -q "$1" 2>&1
}
local_sql "CREATE TABLE m (p UInt8, k UInt64, s String) ENGINE = MergeTree PARTITION BY p ORDER BY k"
mv "$dir"/parts/* "$(find "$dir/local/" -type d -name detached)"
local_sql "ALTER TABLE m ATTACH PARTITION 1"
local_sql "SELECT part_storage_type, rows FROM system.parts WHERE table = 'm' AND active ORDER BY rows"
local_sql "CHECK TABLE m SETTINGS check_query_single_value_result = 1"
local_sql "SELECT * FROM m FORMAT Native" | $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "INSERT INTO t FORMAT Native"
show t

rm -r "$dir"
