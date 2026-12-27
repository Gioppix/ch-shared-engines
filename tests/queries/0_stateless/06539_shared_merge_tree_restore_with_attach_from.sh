#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: `ATTACH TABLE ... FROM` is not supported there

# Otherwise the output of a statement has the warnings of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The last step after `restore_dropped_parts.py`: `ATTACH PARTITION FROM` brings the rows back, and the materialized views of the table do
# not see them a second time. The script leaves out projections, and the table that the rows come from may have fewer than the other one.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
dir="$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE"
mkdir -p "$dir"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function restore()
{
    "$CUR_DIR"/../../../utils/shared-merge-tree/restore_dropped_parts.py --path "$path" --client "$CLICKHOUSE_CLIENT" --compressor "$CLICKHOUSE_COMPRESSOR" "$@" 2>&1
}

function show()
{
    sql "SELECT count(), sum(k), groupBitXor(sipHash64(p, k, s)) FROM t WHERE p = 1; SELECT 'view', sum(c) FROM v"
}

sql "CREATE TABLE t (p UInt8, k UInt64, s String, PROJECTION by_s (SELECT * ORDER BY s)) ENGINE = SharedMergeTree('$path', '1')
    PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 10000, min_rows_for_full_part_storage = 0,
        old_parts_lifetime = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "CREATE MATERIALIZED VIEW v ENGINE = SummingMergeTree ORDER BY p AS SELECT p, count() AS c FROM t GROUP BY p"
sql "INSERT INTO t SELECT 1, number, toString(number) FROM numbers(10)"
sql "INSERT INTO t SELECT 1, number, repeat(toString(number), 10) FROM numbers(100, 5000)"
sql "INSERT INTO t SELECT 2, number, toString(number) FROM numbers(10)"
sql "SELECT name, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active ORDER BY name"
show
sql "ALTER TABLE t DROP PARTITION 1"
show

echo "-- the script"
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%')")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
cat > "$dir/copy.sh" <<EOF
$CLICKHOUSE_CLIENT -q "SELECT * FROM s3('$url\$1', 'clickhouse', 'clickhouse', 'RawBLOB') INTO OUTFILE '\$2' FORMAT RawBLOB"
EOF
restore --entry "$(restore --list | cut -f 1)" --output "$dir/parts" --copy "bash $dir/copy.sh {key} {file}" | sed "s|$dir/||"

echo "-- the parts in a table of clickhouse-local"
function local_sql()
{
    $CLICKHOUSE_LOCAL --path "$dir/local" -q "$1" 2>&1
}
local_sql "CREATE TABLE m (p UInt8, k UInt64, s String) ENGINE = MergeTree PARTITION BY p ORDER BY k"
detached=$(find "$dir/local/" -type d -name detached)
mv "$dir"/parts/* "$detached"
local_sql "ALTER TABLE m ATTACH PARTITION 1"
local_sql "CHECK TABLE m SETTINGS check_query_single_value_result = 1"

echo "-- the same table on the server"
mkdir -p "$CLICKHOUSE_USER_FILES_UNIQUE"
mv "$(dirname "$detached")" "$CLICKHOUSE_USER_FILES_UNIQUE/m"
# The directory is on the local disk, also if new tables are in object storage by default.
sql "ATTACH TABLE m FROM '$CLICKHOUSE_USER_FILES_UNIQUE/m' (p UInt8, k UInt64, s String) ENGINE = MergeTree PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 'default'"
sql "SELECT part_storage_type, rows FROM system.parts WHERE database = currentDatabase() AND table = 'm' AND active ORDER BY rows"

echo "-- and back"
sql "ALTER TABLE t ATTACH PARTITION 1 FROM m"
show
sql "CHECK TABLE t SETTINGS check_query_single_value_result = 1"
sql "DROP TABLE m SYNC"

rm -r "$dir" "$CLICKHOUSE_USER_FILES_UNIQUE"
