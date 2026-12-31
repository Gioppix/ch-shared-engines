#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables failpoints, which work for all tables of the server

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The objects of a table are deleted after its last replica was dropped, but not the ones that another table uses, and none as long as
# the drop has not finished in Keeper.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
root="/clickhouse/shared_merge_tree"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime; SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup"
}
trap disable_failpoints EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Each part is one object, whatever settings the test runner chooses. With recovery, there are more objects, and some of them stay for
# ever, see `06569_shared_merge_tree_clean_dropped_with_recovery`.
function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$2', '$1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_bytes_for_wide_part = 1000000000"
}

# Sets `incarnation` and `url`, the place of all objects of the disk.
function find_table()
{
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'")
    url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
    url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
}

function objects()
{
    echo "s3('$url$1', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

function count_objects()
{
    sql "SELECT (SELECT count() FROM $(objects "*/$incarnation/*/*/*")), (SELECT count() FROM $(objects "recovery/$incarnation/*"))"
}

function show_dropped()
{
    sql "SELECT replaceOne(path, '$path', ''), state, drop_time > now() - INTERVAL 1 HOUR, extract(last_error, 'FAULT_INJECTED')
        FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation'"
}

for replica in r1 r2; do create $replica t; done
find_table t
for i in 0 1 2; do sql "INSERT INTO r1 VALUES ($i)"; done
sql "OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1"
count_objects

echo "-- another table uses the object of one insert"
key=$(sql "SELECT _path FROM $(objects "*/$incarnation/*/i*/*") ORDER BY _path LIMIT 1")
uid=$(awk -F/ '{print $(NF-2) "-" $(NF-1)}' <<< "$key")
referrer="$(printf 'e%.0s' {1..32})-c0"
sql "INSERT INTO system.zookeeper (name, path, value) VALUES
    ('$referrer', '$root/refs/$uid', 'format version: 1\nincarnation: $(printf 'f%.0s' {1..32})\nT: $path/other\nown blobs: 1\nown bytes: 1\n')"

echo "-- one replica is left"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
sql "DROP TABLE r1 SYNC"
show_dropped
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT count(), sum(k) FROM r2 SETTINGS enable_filesystem_cache = 0"
count_objects

echo "-- none is left"
sql "DROP TABLE r2 SYNC"
wait_for "SELECT count() = 1 FROM $(objects "*/$incarnation/*/*/*")"
count_objects
sql "SELECT _path = '$key' FROM $(objects "*/$incarnation/*/*/*")"
show_dropped

echo "-- the other table does not need it any more"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/refs/$uid/$referrer'"
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation'"
count_objects
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$incarnation'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/refs' AND name = '$uid'"

function count_own_references()
{
    sql "SELECT count() FROM system.zookeeper WHERE position(value, 'incarnation: $incarnation') > 0
        AND path IN (SELECT concat('$root/refs/', name) FROM system.zookeeper WHERE path = '$root/refs')"
}

echo "-- the drop stops in the middle, and a detached part uses the object of the part that it has replaced"
create r3 u
find_table u
sql "INSERT INTO r3 VALUES (1)"
sql "INSERT INTO r3 VALUES (2)"
sql "ALTER TABLE r3 DETACH PART 'all_0_0_0'"
count_own_references
sql "SYSTEM ENABLE FAILPOINT smt_drop_table_throw_before_cleanup"
sql "DROP TABLE r3 SYNC" &
wait_for "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation' AND last_error LIKE '%FAULT_INJECTED%'"
show_dropped
count_objects
sql "SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup"
wait
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation'"
count_objects
count_own_references
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables' AND name = '$CLICKHOUSE_DATABASE' AND numChildren > 0"
