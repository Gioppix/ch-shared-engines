#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server, and ends its session with Keeper

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper starts with an older copy of its data, and nothing has happened to these tables since the copy was made. So their own logs show no
# difference, only the marks do. In the meantime, other tables can have begun to use their objects, or other servers can have joined them.
# So nothing may be deleted. The marks belong to a bucket and a prefix, and this test has a prefix of its own.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_dropped_tables_have_no_lifetime"' EXIT

function wait_for()
{
    local end=$((SECONDS + 90))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# A table uses its old session until the task of its session has run, and on a server with many tables that takes a while. Until then, its statements
# fail with `Session expired`, and `is_readonly` is still 0.
function reconnect()
{
    sql "SYSTEM RECONNECT ZOOKEEPER"
    for table in "$@"; do
        wait_for "SELECT count() FROM system.zookeeper WHERE name = 'active'
            AND path IN (SELECT concat('$path/$table/epochs/', name) FROM system.zookeeper WHERE path = '$path/$table/epochs')
            AND ephemeralOwner = (SELECT client_id FROM system.zookeeper_connection WHERE name = 'default')"
    done
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/$1' AND name LIKE 'table-%'"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '$2') ORDER BY k
        SETTINGS disk = disk(type = s3, endpoint = '$place', access_key_id = 'clickhouse', secret_access_key = 'clickhouse'),
            shared_merge_tree_recovery_period_seconds = $3"
}

function objects()
{
    echo "s3('$place$1', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

# The parts of the table, whether the object storage says that it was dropped, and whether Keeper has it.
function show()
{
    sql "SELECT (SELECT count() > 0 FROM $(objects "*/$2/*/*/*")), (SELECT count() FROM $(objects "recovery/$2/en*")),
        (SELECT count() FROM system.zookeeper WHERE path = '$path/$1' AND name = 'table-$2')"
}

function is_registered()
{
    sql "SELECT count() FROM system.shared_merge_tree_dropped WHERE incarnation = '$1'"
}

# This one stays for the audit, which reads only one place.
sql "CREATE TABLE somewhere (k UInt64) ENGINE = SharedMergeTree('$path/somewhere', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO somewhere VALUES (1)"
bucket=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$(get_incarnation somewhere)'")
bucket=$(sed -E 's|([^:])/+|\1/|g' <<< "$bucket")
place="$bucket$CLICKHOUSE_TEST_UNIQUE_NAME/"

for table in last released gone; do create $table 1 1; done
create last_without_recovery 1 0
for table in last released gone last_without_recovery; do sql "INSERT INTO $table VALUES (1)"; done
# The log of the recovery is written once per second. A release build removes the table from Keeper before that, and the row would only be offered as a detached part.
wait_for "SELECT toUInt64(extract(value, 'position: ([0-9]+)')) = (SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/released/log')
    FROM system.zookeeper WHERE path = '$path/released' AND name = 'recovery'"
last=$(get_incarnation last)
last_without_recovery=$(get_incarnation last_without_recovery)
gone=$(get_incarnation gone)
lost=$(get_incarnation released)

# A table that has replaced another one.
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/released'"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'released'"
sql "DETACH TABLE released"
sql "ATTACH TABLE released"
sql "SYSTEM RESTORE REPLICA released FORCE"
sql "SELECT count() FROM released SETTINGS enable_filesystem_cache = 0"
# The lifetime of a dropped table holds the cleaner back until the copy is there.
sql "DROP TABLE gone SYNC"
is_registered "$gone"

echo "-- a mark that this Keeper does not know"
root_id=$(sql "SELECT extract(value, 'root id: ([0-9a-f]{32})') FROM system.zookeeper WHERE path = '$root' AND name = 'id'")
cross="${place}recovery_cross/$root_id"
number=$(sql "SELECT toUInt64OrZero(substring(max(_file), 6)) FROM $(objects "recovery_cross/$root_id/mark-*")")
mark="$cross/mark-$(printf '%020d' $((number + 5)))"
sql "INSERT INTO FUNCTION s3('$mark', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SELECT concat('format version: 1\nid: ', lower(hex(randomString(16))), '\n')"
# What was proven counts for the session.
reconnect last last_without_recovery released

echo "-- the last replica of a table"
sql "DROP TABLE last SYNC"
show last "$last"
sql "DROP TABLE last_without_recovery SYNC"
show last_without_recovery "$last_without_recovery"

echo "-- a lost table is released"
sql "SYSTEM RELEASE LOST TABLE released" | grep -oE -m1 "Cannot release the lost tables. Keeper has started with an older copy of its data"
is_registered "$lost"

echo "-- the cleaner of dropped tables"
sql "SYSTEM ENABLE FAILPOINT smt_dropped_tables_have_no_lifetime"
# Each `DROP` that ends wakes the cleaner, which looks only once per hour otherwise.
sql "CREATE TABLE waker (k UInt64) ENGINE = SharedMergeTree('$path/somewhere', '2') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "DROP TABLE waker SYNC"
wait_for "SELECT last_error LIKE '%Keeper has started with an older copy of its data%' FROM system.shared_merge_tree_dropped WHERE incarnation = '$gone'"
sql "SELECT count() > 0, (SELECT count() FROM $(objects "recovery/$gone/after-d*")) FROM $(objects "*/$gone/*/*/*")"

echo "-- Keeper has all its data again"
curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$mark"
reconnect released
# The names of the replicas that were dropped are still in Keeper.
create last 2 1
create last_without_recovery 2 0
sql "SELECT count() FROM last"
sql "SELECT count() FROM last_without_recovery"
sql "SYSTEM RELEASE LOST TABLE released"
sql "SELECT count() FROM released SETTINGS enable_filesystem_cache = 0"
wait_for "SELECT count() = 0 FROM $(objects "recovery/$gone/tabl*")"
sql "SELECT count() FROM $(objects "*/$gone/*/*/*")"
sql "SELECT count() > 0 FROM $(objects "*/$lost/*/*/*")"

echo "-- a table that was dropped and cleaned, but this Keeper still has it, so only \`end\` is left"
create cleaned 1 1
cleaned=$(get_incarnation cleaned)
sql "SYSTEM STOP CLEANUP cleaned"
sql "INSERT INTO FUNCTION s3('${place}recovery/$cleaned/end', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SELECT 'format version: 1\ndecision: dropped\nroot id: $root_id\n'"
sql "DETACH TABLE cleaned"
for object in $(sql "SELECT DISTINCT substring(_path, position(_path, '/') + 1)
    FROM $(objects "{recovery/$cleaned/*,recovery_index/*/$cleaned}") WHERE _file != 'end'"); do
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$bucket$object"
done
sql "ATTACH TABLE cleaned"
wait_for "SELECT zookeeper_exception LIKE '%was dropped or recovered, but Keeper still has it%' FROM system.replicas
    WHERE database = currentDatabase() AND table = 'cleaned'"
# The parts of such a table are not read.
sql "DROP TABLE cleaned SYNC SETTINGS max_table_size_to_drop = 0"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/cleaned' AND name = 'table-$cleaned'"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path/cleaned'; rm '$root/tables/$cleaned'"

echo "-- nothing is left in this place"
for table in last last_without_recovery; do sql "SYSTEM DROP REPLICA '1' FROM TABLE $table"; done
for table in last last_without_recovery released; do sql "DROP TABLE $table SYNC"; done
wait_for "SELECT count() = 0 FROM system.shared_merge_tree_dropped WHERE prefix LIKE '%$CLICKHOUSE_TEST_UNIQUE_NAME%'"
sql "SELECT count() FROM $(objects "*/*/*/*/*") WHERE _path NOT LIKE '%/recovery%'"
# These objects stay for ever, so that nobody recovers the tables. The audit does not know them, because it reads only one place.
for object in $(sql "SELECT DISTINCT substring(_path, position(_path, '/') + 1) FROM $(objects "recovery/*/*")"); do
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$bucket$object"
done
