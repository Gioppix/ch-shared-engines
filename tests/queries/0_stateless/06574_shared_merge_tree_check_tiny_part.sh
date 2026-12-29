#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The server logs an error for the missing object.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica that got a tiny part from the log entry has all of it in memory, so it answers queries without the object. But only the object
# lasts. So `CHECK TABLE` has to look at it.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_parallel_replicas 0 -q "$1"
}

for replica in 1 2; do
    sql "CREATE TABLE t$replica (k UInt64, s String) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
done
sql "INSERT INTO t1 VALUES (1, 'one row')"
sql "SYSTEM SYNC REPLICA t2"
sql "SELECT count() FROM t2 FORMAT Null"

root=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)')), extract(value, 'prefix: ([^\\n]*)')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%') FORMAT TSV")
bucket=$(cut -f 1 <<< "$root" | sed -E 's|([^:])/+|\1/|g; s|/$||')
prefix=$(cut -f 2 <<< "$root" | sed -E 's|^/+||; s|/+$||')
key=$(sql "SELECT extract(value, 'blob: ([^\\t]*)') FROM system.zookeeper WHERE path = '$path/parts'")
object="s3('$bucket/$prefix/$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')"
content=$(sql "SELECT base64Encode(data) FROM $object")

function check_table()
{
    sql "CHECK TABLE t2 SETTINGS check_query_single_value_result = 0" 2>&1 | cut -f 1,2
}

check_table
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$bucket/$prefix/$key"
check_table
sql "SELECT count(), sum(length(s)) FROM t2"
# With other bytes of the same length
sql "INSERT INTO FUNCTION $object SELECT concat(substring(base64Decode('$content'), 1, length(base64Decode('$content')) - 1), 'x') SETTINGS s3_truncate_on_insert = 1"
check_table
sql "INSERT INTO FUNCTION $object SELECT base64Decode('$content') SETTINGS s3_truncate_on_insert = 1"
check_table
