#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper has lost the first ALTER that gave the table another sorting key than its primary key. The server still has the new definition, and the
# recovery goes back to the old one.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function show_keys()
{
    sql "SELECT primary_key, sorting_key, position(create_table_query, 'PRIMARY KEY') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 't'"
}

alter="ALTER TABLE t ADD COLUMN z UInt64, MODIFY ORDER BY (a, z)"

sql "CREATE TABLE t (a UInt64, b UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY a
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000"
sql "$alter"
show_keys
sql "INSERT INTO t SELECT 1, number, 10 - number FROM numbers(10)"
# The `ALTER` has returned when the object storage had the log up to it. Without that object, it is lost like one that has not returned yet.
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation' FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" \
    "$directory/delta-0000000001-00000000000000000000"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "SYSTEM RESTORE REPLICA t FORCE"
show_keys
# The definition on the disk is the old one, too.
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
show_keys
sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"

sql "$alter"
show_keys
# The part has the order of the new key.
name=$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 't'")
sql "ALTER TABLE t ATTACH PART '$name' SETTINGS allow_attach_unconfirmed_parts = 1"
sql "SELECT count(), groupArray(z) FROM (SELECT z FROM t ORDER BY a, z)"
