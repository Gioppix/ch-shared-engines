#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper has lost the first ALTER that gave the table another sorting key than its primary key. The servers still have the new definition, and the
# recovery goes back to the old one.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function show_keys()
{
    sql "SELECT name, primary_key, sorting_key, position(create_table_query, 'PRIMARY KEY') > 0 FROM system.tables WHERE database = currentDatabase() ORDER BY name"
}

alter="ALTER TABLE t1 ADD COLUMN z UInt64, MODIFY ORDER BY (a, z)"

for replica in 1 2; do
    sql "CREATE TABLE t$replica (a UInt64, b UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY a
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000"
done
sql "$alter"
sql "SYSTEM SYNC REPLICA t2"
show_keys
sql "INSERT INTO t1 SELECT 1, number, 10 - number FROM numbers(10)"
# The `ALTER` has returned when the object storage had the log up to it. Without that object, it is lost like one that has not returned yet.
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/', name)
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation' FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" \
    "$directory/delta-0000000001-00000000000000000000"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
for replica in 1 2; do
    sql "DETACH TABLE t$replica"
    sql "ATTACH TABLE t$replica"
done
sql "SYSTEM RESTORE REPLICA t1 FORCE"
sql "SYSTEM RESTORE REPLICA t2"
show_keys
# The definition on the disk is the old one, too.
for replica in 1 2; do
    sql "DETACH TABLE t$replica"
    sql "ATTACH TABLE t$replica"
done
show_keys
sql "SELECT table, is_readonly FROM system.replicas WHERE database = currentDatabase() ORDER BY table"

sql "$alter"
sql "SYSTEM SYNC REPLICA t2"
show_keys
# The part has the order of the new key.
name=$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 't1'")
sql "ALTER TABLE t1 ATTACH PART '$name' SETTINGS allow_attach_unconfirmed_parts = 1"
sql "SELECT count(), groupArray(z) FROM (SELECT z FROM t1 ORDER BY a, z)"
