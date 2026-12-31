#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A server does not touch the objects of a dropped table before the time has passed, nor if another server looks after them, nor if they
# are in another place.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
root="/clickhouse/shared_merge_tree"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function clean_up()
{
    sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
    $CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/dropped_tables/$elsewhere'" > /dev/null 2>&1
}
trap clean_up EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Sets `incarnation`. Without recovery, because the number of objects would change with it.
function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', 'r') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            min_bytes_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000"
    sql "INSERT INTO $1 VALUES (1)"
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'")
}

function count_objects()
{
    sql "SELECT (SELECT count() FROM s3('$url*/$kept/*/*/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')),
        (SELECT count() FROM s3('${url}recovery/$kept/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8'))"
}

function get_registration()
{
    sql "SELECT $1 FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$2'"
}

create t
kept=$incarnation
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$kept'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
count_objects

echo "-- too early"
sql "DROP TABLE t SYNC"
# The server has taken the lease and has given it back.
wait_for "SELECT cversion >= 2 FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$kept'"
count_objects
sql "SELECT state, last_error FROM system.shared_merge_tree_dropped WHERE incarnation = '$kept'"

echo "-- another server has the lease of this table, and another table was in another bucket"
sql "INSERT INTO system.zookeeper (name, path, value) VALUES
    ('cleaner', '$root/dropped_tables/$kept', 'format version: 1\nepoch: $(printf 'e%.0s' {1..32})\n')"
elsewhere=$(sql "SELECT lower(hex(sipHash128('$CLICKHOUSE_DATABASE')))")
sql "INSERT INTO system.zookeeper (name, path, value)
    SELECT '$elsewhere', '$root/dropped_tables', replaceOne(replaceAll(value, '$kept', '$elsewhere'), '\nbucket: ', '\nbucket: other-')
    FROM system.zookeeper WHERE path = '$root/dropped_tables' AND name = '$kept'"
get_registration "countSubstrings(value, '\nbucket: other-')" "$elsewhere"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
# Between the end of the first one and the end of the second one, the server has gone through the whole list.
for table in u v; do
    create $table
    sql "DROP TABLE $table SYNC"
    wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation'"
done
count_objects
get_registration "numChildren" "$kept"
get_registration "numChildren" "$elsewhere"
# The server has read it, too.
sql "SELECT path = '$path/t', state, last_error FROM system.shared_merge_tree_dropped WHERE incarnation = '$elsewhere'"

echo "-- the other server has gone"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/dropped_tables/$kept/cleaner'"
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE incarnation = '$kept'"
count_objects
get_registration "numChildren" "$elsewhere"
