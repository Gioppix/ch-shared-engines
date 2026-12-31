#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database, long
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: ATTACH with a definition and a UUID
# long: a sweep waits for a mark that is newer than the object, which takes up to 30 seconds

# The client also prints log messages of the server, for example that such an ATTACH is not recommended.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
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

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

# One for each insert, also if no record names it any more.
function select_objects()
{
    local incarnation url
    incarnation=$(get_incarnation "$1")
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
    sql "SYSTEM START CLEANUP ${1}_2"
    while ((SECONDS < end)); do
        [[ $(get_swept "$1") != "$before" ]] && return
        sleep 0.1
    done
    echo "timeout: no sweep"
}

# Two inserts are merged, and their objects are deleted. Then the one of the first insert comes back, like an upload that has arrived too late. The
# second replica was not created here but attached, with a lifetime of 0. Only this one is left.
function create_with_orphan()
{
    local name=$1 settings key bucket
    # The test runner gives random settings to a `CREATE`, but not to an `ATTACH`, and these two have to be equal.
    settings="index_granularity = 8192, index_granularity_bytes = 10485760,
        storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $2, old_parts_lifetime = 0, cleanup_delay_period = 1,
        cleanup_delay_period_random_add = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    sql "CREATE TABLE ${name}_1 (k UInt64) ENGINE = SharedMergeTree('$path/$name', '1') ORDER BY k SETTINGS $settings"
    sql "INSERT INTO ${name}_1 VALUES (1)"
    key=$(select_objects "$name" "substring(_path, position(_path, '/') + 1)")
    sql "INSERT INTO ${name}_1 VALUES (2)"
    sql "OPTIMIZE TABLE ${name}_1 FINAL SETTINGS optimize_throw_if_noop = 1"
    sql "ATTACH TABLE ${name}_2 UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64) ENGINE = SharedMergeTree('$path/$name', '2') ORDER BY k
        SETTINGS $settings, shared_merge_tree_orphaned_objects_lifetime = 0"
    sql "SYSTEM RESTORE REPLICA ${name}_2"
    wait_for_objects "$name" 0
    sql "SYSTEM STOP CLEANUP ${name}_2"
    sql "DETACH TABLE ${name}_1 SYNC"
    bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$(get_incarnation "$name")'")
    sql "INSERT INTO FUNCTION s3('$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket$key")', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT 'late'"
    select_objects "$name" "count()"
}

echo "-- two tables, each with an object that belongs to nobody"
create_with_orphan recoverable 1
create_with_orphan plain 0

echo "-- without recovery it goes as soon as a mark is newer"
wait_for_objects plain 0 "SYSTEM START CLEANUP plain_2"
select_objects plain "count()"

echo "-- with recovery it stays, although it is older"
sweep recoverable
select_objects recoverable "count()"

echo "-- only its age has kept it"
sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
sweep recoverable
select_objects recoverable "count()"
sql "SELECT (SELECT groupArray(k) FROM recoverable_2), (SELECT groupArray(k) FROM plain_2)"
for name in recoverable plain; do sql "ATTACH TABLE ${name}_1"; done
