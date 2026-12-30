#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database, long
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: ATTACH with a definition and a UUID
# long: a sweep waits for a mark that is newer than the object, which takes up to 30 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# If Keeper loses entries, the objects of the last inserts look as if they belonged to nobody until somebody recovers the table. So a table with
# recovery needs a lifetime of at least one day for them. `CREATE` checks that, but a table that is loaded can have less, from the configuration of
# the server or, like here, from an `ATTACH` with a definition.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"' EXIT

function get_swept()
{
    sql "SELECT extract(value, 'swept: ([0-9]+)') FROM system.zookeeper WHERE path = '$path/$1' AND name = 'last_cleaning'"
}

# One for each part, also if no record names it any more.
function select_objects()
{
    local incarnation url
    incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'")
    url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
    url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
    sql "SELECT $2 FROM s3('${url}*/$incarnation/*/i*/0', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

function wait_for_objects()
{
    local end=$((SECONDS + 180))
    while ((SECONDS < end)); do
        [[ $(select_objects "$1" "count()") == "$2" ]] && return
        [[ -z ${3:-} ]] || sql "$3"
        sleep 0.5
    done
    echo "timeout: not $2 objects in $1"
}

function sweep()
{
    local before end=$((SECONDS + 180))
    before=$(get_swept "$1")
    sql "SYSTEM START CLEANUP $1"
    while ((SECONDS < end)); do
        [[ $(get_swept "$1") != "$before" ]] && return
        sleep 0.1
    done
    echo "timeout: no sweep"
}

# A table that is loaded with a lifetime of 0, and an object that comes back after its part was deleted, like an upload that has arrived too late.
function create_with_orphan()
{
    local name=$1 key uuid definition
    definition="(k UInt64) ENGINE = SharedMergeTree('$path/$name', '1') PARTITION BY k ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $2, old_parts_lifetime = 0, cleanup_delay_period = 1,
            cleanup_delay_period_random_add = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    sql "CREATE TABLE $name $definition"
    sql "INSERT INTO $name VALUES (1)"
    key=$(select_objects "$name" "substring(_path, position(_path, '/') + 1)")
    sql "INSERT INTO $name VALUES (2)"
    sql "ALTER TABLE $name DROP PARTITION 1"
    wait_for_objects "$name" 1
    uuid=$(sql "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$name'")
    sql "DETACH TABLE $name SYNC"
    sql "ATTACH TABLE $name UUID '$uuid' $definition, shared_merge_tree_orphaned_objects_lifetime = 0"
    sql "SYSTEM STOP CLEANUP $name"
    bucket=$(sql "SELECT DISTINCT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path/$name') > 0")
    sql "INSERT INTO FUNCTION s3('$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket$key")', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT 'late'"
    select_objects "$name" "count()"
}

echo "-- two tables, each with an object that belongs to nobody"
create_with_orphan recoverable 1
create_with_orphan plain 0

echo "-- without recovery it goes as soon as a mark is newer"
wait_for_objects plain 1 "SYSTEM START CLEANUP plain"
select_objects plain "count()"

echo "-- with recovery it stays, although it is older"
sweep recoverable
select_objects recoverable "count()"

echo "-- only its age has kept it"
sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
sweep recoverable
select_objects recoverable "count()"
sql "SELECT (SELECT groupArray(k) FROM recoverable), (SELECT groupArray(k) FROM plain)"
