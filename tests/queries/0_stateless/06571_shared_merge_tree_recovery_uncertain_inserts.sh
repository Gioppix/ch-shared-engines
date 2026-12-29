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

# An insert does not wait until the object storage knows that it was committed. If Keeper loses the table, a recovery offers
# the inserts of the last seconds as detached parts, because nobody knows which of them the clients take for successful.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_error()
{
    sql "$1" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
}

function show_detached()
{
    sql "SELECT name, partition_id, reason, bytes_on_disk > 0, modification_time BETWEEN now() - INTERVAL 1 HOUR AND now() + INTERVAL 1 MINUTE
        FROM system.detached_parts WHERE database = currentDatabase() AND table = 'found_$kind' ORDER BY name"
}

function show_rows()
{
    sql "SELECT p, count(), sum(k) FROM found_$kind GROUP BY p ORDER BY p"
}

sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"

for kind in packed projection full; do
    echo "-- $kind"
    columns="p UInt8, k UInt64, v String"
    [[ $kind == projection ]] && columns+=", PROJECTION s (SELECT v, sum(k) GROUP BY v)"
    [[ $kind == full ]] && max_bytes=0 || max_bytes=1000000000
    settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, min_bytes_for_full_part_storage = $max_bytes,
        shared_merge_tree_disable_merges_and_mutations_assignment = 1, index_granularity = 8192, index_granularity_bytes = 10485760"

    sql "CREATE TABLE lost_$kind ($columns) ENGINE = SharedMergeTree('$path/$kind', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
    sql "INSERT INTO lost_$kind SELECT 1, number, 'a' FROM numbers(10)"
    # The first attempt is not committed, and its objects stay. The second one is.
    repeated="INSERT INTO lost_$kind SETTINGS insert_deduplication_token = 'repeated' VALUES (1, 100, 'b')"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
    get_error "$repeated"
    sql "$repeated"
    dropped="INSERT INTO lost_$kind SETTINGS insert_deduplication_token = 'dropped' VALUES (3, 400, 'e')"
    sql "$dropped"
    # It returns when the object storage has everything before it.
    sql "ALTER TABLE lost_$kind DROP PARTITION 3"

    failed="INSERT INTO lost_$kind SETTINGS insert_deduplication_token = 'failed' VALUES (1, 200, 'c')"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
    get_error "$failed"
    sql "INSERT INTO lost_$kind SELECT number % 2 + 1, number + 300, 'd' FROM numbers(10)"
    # The same token as before, but its rows were dropped. So this is another insert, and nobody else has its rows.
    sql "$dropped"

    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/$kind' 1000"
    sql "ATTACH TABLE found_$kind UUID '$(sql "SELECT generateUUIDv4()")' ($columns)
        ENGINE = SharedMergeTree('$path/$kind', '1') PARTITION BY p ORDER BY k SETTINGS $settings"
    sql "SYSTEM RESTORE REPLICA found_$kind" | grep -o -m1 "only the nodes of the table are gone"
    sql "SYSTEM RESTORE REPLICA found_$kind FORCE"
    show_rows
    # The table has the tokens of the first attempt of the repeated insert, and its reason says so. It is not left out, because an insert of
    # the same data after the deduplication window looks the same.
    show_detached

    # The table knows the tokens of the inserts that it has.
    sql "${repeated/lost/found}"
    sql "${failed/lost/found}"
    show_rows

    name=$(sql "SELECT max(name) FROM system.detached_parts WHERE database = currentDatabase() AND table = 'found_$kind' AND partition_id = '1'")
    get_error "ALTER TABLE found_$kind ATTACH PART '$name'"
    get_error "ALTER TABLE found_$kind ATTACH PARTITION 2"
    sql "ALTER TABLE found_$kind DETACH PARTITION 1"
    sql "ALTER TABLE found_$kind ATTACH PARTITION 1"
    show_rows
    show_detached | wc -l
    sql "ALTER TABLE found_$kind DROP DETACHED PARTITION 2 SETTINGS allow_drop_detached = 1"
    show_detached
done
