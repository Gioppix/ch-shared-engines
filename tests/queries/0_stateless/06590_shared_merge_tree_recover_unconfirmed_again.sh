#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Nobody has decided about the inserts that a recovery has offered, and Keeper is lost again. The client has repeated one of them in the meantime.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function recover()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/$kind' 1000"
    sql "DETACH TABLE $kind"
    sql "ATTACH TABLE $kind"
    sql "SYSTEM RESTORE REPLICA $kind FORCE"
    sql "SELECT k FROM $kind ORDER BY k"
    sql "SELECT partition_id, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = '$kind' ORDER BY ALL"
}

for kind in packed full; do
    echo "-- $kind"
    [[ $kind == full ]] && max_bytes=0 || max_bytes=1000000000
    sql "CREATE TABLE $kind (k UInt8) ENGINE = SharedMergeTree('$path/$kind', '1') PARTITION BY k ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, min_bytes_for_full_part_storage = $max_bytes"
    sql "INSERT INTO $kind VALUES (1)"
    sql "INSERT INTO $kind VALUES (2)"
    recover
    sql "INSERT INTO $kind VALUES (1)"
    sql "INSERT INTO $kind VALUES (9)"
    # It returns when the object storage has everything before it.
    sql "ALTER TABLE $kind DROP PARTITION 9"
    recover
    name=$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = '$kind' AND partition_id = '2'")
    sql "ALTER TABLE $kind ATTACH PART '$name' SETTINGS allow_attach_unconfirmed_parts = 1"
    sql "SELECT k FROM $kind ORDER BY k"
done
