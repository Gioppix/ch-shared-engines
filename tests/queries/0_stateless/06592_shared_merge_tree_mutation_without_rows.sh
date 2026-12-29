#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation that leaves no rows removes its source and adds no part. With `ttl_only_drop_parts`, it has deleted the objects of the new part by
# then, so in full storage it could never be committed.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1
}

# $1: the table, $2: its TTL
function create()
{
    sql "CREATE TABLE $1 (d DateTime, id UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', '1') ORDER BY id TTL d + INTERVAL $2
        SETTINGS storage_policy = 's3_cache', ttl_only_drop_parts = 1, materialize_ttl_recalculate_only = 0,
            min_bytes_for_wide_part = $size, min_rows_for_wide_part = $size, min_bytes_for_full_part_storage = 0"
    # No merge may apply the TTL.
    sql "SYSTEM STOP TTL MERGES $1"
    sql "INSERT INTO $1 SELECT now() - INTERVAL 10 DAY, number, number FROM numbers(5)"
}

function show()
{
    sql "SELECT 'rows', count(), 'parts', (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active),
        'mutations', (SELECT countIf(is_done), countIf(NOT is_done) FROM system.mutations WHERE database = currentDatabase() AND table = '$1') FROM $1"
    sql "INSERT INTO $1 VALUES (now(), 10, 10)"
    sql "SELECT 'after an insert', count(), sum(v) FROM $1"
}

for type in compact wide; do
    size=0
    [[ $type == compact ]] && size=1000000000

    echo "-- $type: MATERIALIZE TTL"
    create "materialize_$type" "1 DAY"
    sql "ALTER TABLE materialize_$type MATERIALIZE TTL"
    show "materialize_$type"

    echo "-- $type: MODIFY TTL"
    create "modify_$type" "1 YEAR"
    sql "ALTER TABLE modify_$type MODIFY TTL d + INTERVAL 1 DAY"
    show "modify_$type"

    echo "-- $type: DELETE"
    create "delete_$type" "1 YEAR"
    sql "ALTER TABLE delete_$type DELETE WHERE 1"
    show "delete_$type"
done
