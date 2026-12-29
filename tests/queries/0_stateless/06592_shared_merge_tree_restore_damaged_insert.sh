#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper has lost the table, and an object of an insert that nobody knows to be confirmed is damaged. The table is recovered without this
# insert, and the statement says so to the client.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

sql "CREATE TABLE t (k UInt8) ENGINE = SharedMergeTree('$path', '1') PARTITION BY k ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, min_bytes_for_full_part_storage = 0,
        shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO t VALUES (1)"

incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
sql "SYSTEM FLUSH LOGS blob_storage_log"
key=$(sql "SELECT min(remote_path) FROM system.blob_storage_log WHERE event_date >= yesterday() AND event_type = 'Upload'
    AND position(remote_path, '/$incarnation/') > 0 AND match(remote_path, '/i[0-9]+/0$')")
# The part has several objects, and its manifest names the size of each one.
sql "INSERT INTO FUNCTION s3('$url$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SETTINGS s3_truncate_on_insert = 1 SELECT repeat('longer than before', 100)"
sql "INSERT INTO t VALUES (2)"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
$CLICKHOUSE_CLIENT --send_logs_level warning -q "SYSTEM RESTORE REPLICA t FORCE" 2>&1 |
    grep -o "[0-9]* of the inserts from the time of the loss had finished, but the table does not offer them"
sql "SELECT partition_id, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = 't'"

sql "INSERT INTO t VALUES (3)"
sql "SELECT k FROM t"
