#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: drops the caches of the server

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Nobody of this Keeper may delete an object as long as the epoch of the replica is open. But if the table was recovered in another Keeper, its
# servers do. Then no data is lost, and the query has to say that.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 90))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Reads from the object storage and not from a cache.
function query()
{
    local output
    sql "SYSTEM DROP MARK CACHE; SYSTEM DROP PRIMARY INDEX CACHE"
    output=$(sql "SELECT uniqExact(s) FROM t SETTINGS enable_filesystem_cache = 0, use_query_condition_cache = 0")
    grep -oE "Data is lost|It is not known whether data is lost|The table was recovered in another Keeper|^[0-9]+$" <<< "$output" | head -n 1
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1
}

function delete_object()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$1"
}

function write_object()
{
    sql "INSERT INTO FUNCTION s3('$1', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT $2"
}

# The part is one object, and it is too large to be read as a whole when it is opened.
sql "CREATE TABLE t (k UInt64, s String) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000, min_bytes_for_full_part_storage = '1T',
        min_rows_for_full_part_storage = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO t SELECT number, randomPrintableASCII(100) FROM numbers(10000)"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
prefix=$(sql "SELECT extract(value, 'prefix: ([^\\n]*)') FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket$prefix/")
bucket=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket")
object="$bucket$(sql "SELECT substring(_path, position(_path, '/') + 1) FROM s3('$url*/$incarnation/*/i*/0', 'clickhouse', 'clickhouse', 'One', 'x UInt8')")"
copy="$bucket$CLICKHOUSE_TEST_UNIQUE_NAME/copy"
write_object "$copy" "x FROM s3('$object', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')"
query

echo "-- nobody has recovered the table"
delete_object "$object"
query

echo "-- the object storage gives no answer that can be read"
end="${url}recovery/$incarnation/end"
write_object "$end" "'damaged'"
query
delete_object "$end"

echo "-- somebody has recovered it"
generation=$(sql "SELECT toUInt64(extract(value, 'generation: ([0-9]+)')) FROM system.zookeeper WHERE path = '$path' AND name = 'recovery'")
write_object "${url}recovery/$incarnation/generation-$(printf %010d "$generation")" "'format version: 1\ndecision: closed\n'"
query
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%recovered in another Keeper%' FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
query

echo "-- the same if the server starts afterwards"
sql "DETACH TABLE t"
sql "SYSTEM DROP FILESYSTEM CACHE"
sql "ATTACH TABLE t"
query

echo "-- the object is there again"
write_object "$object" "x FROM s3('$copy', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')"
delete_object "$copy"
wait_for "SELECT uniqExact(s) = 10000 FROM t"
query
