#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `ttl_only_drop_parts`, a mutation puts an empty part in the place of a part whose rows have all expired. It may do that only by times that it
# has calculated itself, and not if a later mutation can still change them.
# The parts are small and packed. A mutation that drops a part in full storage still fails, so the random settings must not choose that.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1
}

# A table with one part of 5 rows, which are older than its TTL. No merge applies the TTL.
function create()
{
    sql "CREATE TABLE $1 (d DateTime, id UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', '1') ORDER BY id TTL d + INTERVAL 1 DAY
        SETTINGS storage_policy = 's3_cache', ttl_only_drop_parts = 1, materialize_ttl_recalculate_only = 0,
            min_bytes_for_wide_part = $size, min_rows_for_wide_part = $size, min_bytes_for_full_part_storage = 1000000000,
            replicated_max_mutations_in_one_entry = 1"
    sql "SYSTEM STOP TTL MERGES $1"
    sql "INSERT INTO $1 SELECT now() - INTERVAL 10 DAY, number, number FROM numbers(5)"
}

function show()
{
    sql "SELECT '$1', count(), sum(v) FROM $1"
}

for type in compact wide; do
    size=0
    [[ $type == compact ]] && size=1000000000

    echo "-- $type: the TTL is longer now, and an UPDATE of another column does not calculate it"
    create "longer_$type"
    sql "ALTER TABLE longer_$type MODIFY TTL d + INTERVAL 1 YEAR SETTINGS materialize_ttl_after_modify = 0"
    sql "ALTER TABLE longer_$type UPDATE v = v + 1 WHERE 1"
    show "longer_$type"

    echo "-- $type: a mutation that comes after MATERIALIZE TTL, and is done by another job, saves the rows"
    create "saved_$type"
    sql "SYSTEM STOP MERGES saved_$type"
    sql "ALTER TABLE saved_$type MATERIALIZE TTL SETTINGS mutations_sync = 0"
    sql "ALTER TABLE saved_$type UPDATE d = toDateTime('2100-01-01 00:00:00') WHERE 1 SETTINGS mutations_sync = 0"
    sql "SYSTEM START MERGES saved_$type"
    sql "ALTER TABLE saved_$type UPDATE v = v + 1 WHERE 1"
    show "saved_$type"

    echo "-- $type: MATERIALIZE TTL alone still drops the part"
    create "expired_$type"
    sql "ALTER TABLE expired_$type MATERIALIZE TTL"
    show "expired_$type"
done
