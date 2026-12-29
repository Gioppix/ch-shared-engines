#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
    "
    ' EXIT

# A recovery offers the inserts of the last seconds as detached parts, because nobody knows whether the clients have repeated them. So an
# ATTACH PART brings the deduplication tokens of the insert with it, and is refused if the table has one of them.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_error()
{
    sql "$1" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
}

function insert()
{
    sql "INSERT INTO $1_$kind SETTINGS insert_deduplication_token = '$2' VALUES ($3)"
}

# The parts of a partition in the order of their inserts.
function attach()
{
    local name
    name=$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'found_$kind' AND partition_id = '$1'
        ORDER BY min_block_number LIMIT 1 OFFSET $2")
    echo "ALTER TABLE found_$kind ATTACH PART '$name'"
}

function show_rows()
{
    sql "SELECT p, groupArray(k) FROM (SELECT p, k FROM found_$kind ORDER BY p, k) GROUP BY p ORDER BY p"
}

sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"

for kind in packed full; do
    echo "-- $kind"
    [[ $kind == full ]] && max_bytes=0 || max_bytes=1000000000
    settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, min_bytes_for_full_part_storage = $max_bytes,
        shared_merge_tree_disable_merges_and_mutations_assignment = 1, index_granularity = 8192, index_granularity_bytes = 10485760"

    sql "CREATE TABLE lost_$kind (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/$kind', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
    # The first attempt was not committed. Nobody can see that in its objects.
    sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
    insert lost twice "1, 100" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
    insert lost twice "1, 100"
    insert lost once "2, 200"
    insert lost repeated "3, 300"

    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/$kind' 1000"
    sql "ATTACH TABLE found_$kind UUID '$(sql "SELECT generateUUIDv4()")' (p UInt8, k UInt64)
        ENGINE = SharedMergeTree('$path/$kind', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
    sql "SYSTEM RESTORE REPLICA found_$kind FORCE"
    show_rows
    sql "SELECT partition_id, count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'found_$kind' GROUP BY ALL ORDER BY ALL"

    echo "-- two attempts of one insert"
    sql "$(attach 1 0)"
    get_error "$(attach 1 0)"
    show_rows

    echo "-- the client repeats the insert after the ATTACH"
    sql "$(attach 2 0)"
    insert found once "2, 200"
    show_rows

    echo "-- the client has repeated the insert before the ATTACH"
    insert found repeated "3, 300"
    get_error "$(attach 3 0)"
    show_rows
    echo "-- its rows were dropped since"
    sql "ALTER TABLE found_$kind DROP PARTITION 3"
    sql "$(attach 3 0)"
    insert found repeated "3, 300"
    show_rows

    echo "-- without deduplication"
    sql "$(attach 1 0) SETTINGS deduplicate_insert = 'disable'"
    show_rows
    sql "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'found_$kind'"
done
