#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A drop deletes only what is proven to belong to the dropped table: not the last object of a living table that is registered as dropped
# by mistake, and not a node with a UUID in its name that somebody else has created.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
root="/clickhouse/shared_merge_tree"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree($2) ORDER BY k SETTINGS storage_policy = 's3_cache'${3:+, $3}"
}

# The last parameter is a part of the reason why nothing is deleted.
function register_as_dropped()
{
    local name=$1 settings=$2 reason=$3 incarnation url count_table_object
    create "$name" "'$path/$name', '1'" "$settings"
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$name' AND name LIKE 'table-%'")
    url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
    url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
    # Nobody has decided that the table is deleted.
    count_table_object="SELECT count() FROM s3('${url}recovery/$incarnation/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8') WHERE _file IN ('table', 'after-drop')"
    sql "$count_table_object"
    sql "INSERT INTO system.zookeeper (name, path, value)
        SELECT name, '$root/dropped_tables', value FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'"
    sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
    # The end of a drop wakes the task that deletes.
    create other "'$path/other_$name', '1'"
    sql "DROP TABLE other SYNC"
    wait_for "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation = '$incarnation' AND last_error LIKE '%$reason%'"
    sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
    sql "$count_table_object"
    $CLICKHOUSE_KEEPER_CLIENT -q "rmr '$root/dropped_tables/$incarnation'"
    sql "DETACH TABLE $name; ATTACH TABLE $name"
    sql "INSERT INTO $name VALUES (42)"
    sql "SELECT k FROM $name"
}

echo "-- a living table without parts is registered as dropped"
register_as_dropped living "shared_merge_tree_recovery_period_seconds = 0" "is registered as dropped, but"
echo "-- the same with recovery: the object storage does not say either that it was dropped"
register_as_dropped with_recovery "" "that says that it was dropped"

echo "-- a path that was written by hand"
name="13572468-0246-4246-8246-123456abcdef"
for value in "" "theirs"; do
    create literal "'$path/$name/s1', '1'"
    sql "INSERT INTO system.zookeeper (name, path, value) VALUES ('$name', '$path', '$value')"
    sql "DROP TABLE literal SYNC"
    sql "SELECT value, numChildren FROM system.zookeeper WHERE path = '$path' AND name = '$name'"
done
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/$name'"

echo "-- a path that was made from the UUID of the table"
uuid=$(sql "SELECT generateUUIDv4()")
create "own UUID '$uuid'" "'$path/{uuid}/s1', '1'"
sql "SELECT numChildren FROM system.zookeeper WHERE path = '$path' AND name = '$uuid'"
sql "DROP TABLE own SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = '$uuid'"
