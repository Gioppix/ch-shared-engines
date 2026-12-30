#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# After Keeper has lost entries, the objects of the last inserts look like the ones of an insert that has failed. A sweep must not delete
# them before anybody can recover the table.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function run()
{
    local output
    output=$($CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1)
    [[ -z $output ]] && echo OK || grep -oE "\([A-Z_]{4,}\)|[^ ]* is [0-9]+, but" <<< "$output" | sort -u
}

function create()
{
    echo "$1 $2: $3"
    run "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$2', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', index_granularity = 8192, index_granularity_bytes = 10485760, $3"
}

create r1 recovery "shared_merge_tree_recovery_period_seconds = 1000, shared_merge_tree_orphaned_objects_lifetime = 86399"
create r1 recovery "shared_merge_tree_recovery_period_seconds = 1000, shared_merge_tree_orphaned_objects_lifetime = 86400"
echo "-- the table has recovery, also if the statement for another replica does not say so"
create r2 recovery "shared_merge_tree_orphaned_objects_lifetime = 0"
create r2 recovery "merge_max_block_size = 8192"
create other other "shared_merge_tree_orphaned_objects_lifetime = 0"
create other other "shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_orphaned_objects_lifetime = 0"
echo "-- the table has none, also if the statement for another replica does not say so"
create other2 other "shared_merge_tree_orphaned_objects_lifetime = 0"

echo "-- ALTER"
run "ALTER TABLE r1 MODIFY SETTING shared_merge_tree_orphaned_objects_lifetime = 3600"
run "ALTER TABLE r2 MODIFY SETTING shared_merge_tree_orphaned_objects_lifetime = 3600"
run "ALTER TABLE r1 MODIFY SETTING shared_merge_tree_orphaned_objects_lifetime = 100000"
run "ALTER TABLE r1 RESET SETTING shared_merge_tree_orphaned_objects_lifetime"
run "ALTER TABLE other MODIFY SETTING shared_merge_tree_orphaned_objects_lifetime = 3600"
run "ALTER TABLE other2 MODIFY SETTING shared_merge_tree_orphaned_objects_lifetime = 3600"

run "INSERT INTO r1 VALUES (1)"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA r2; SELECT * FROM r2"
