#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: enables failpoints, which work for all tables of the server
# long: waits for the timeout of a session

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_create_table_throw_after_join;
        SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash;
        SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup;
        SYSTEM DISABLE FAILPOINT smt_join_throw_before_confirmation;
        SYSTEM DISABLE FAILPOINT smt_join_throw_before_request;
    "
}
trap disable_failpoints EXIT

# What `CREATE` and `ATTACH` do with what they find at the path of a table.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function create()
{
    local name=$1 table_path=$2 replica=$3 uuid=${4:-}
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $name ${uuid:+UUID '$uuid'} (k UInt64) ENGINE = SharedMergeTree('$table_path', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache'" 2>&1
}

function expect()
{
    local error=$1
    shift
    local output
    output=$("$@" 2>&1)
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

function wait_for()
{
    for _ in {1..300}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

echo "-- a node with foreign children, and one without children"
keeper "touch '/clickhouse'; touch '/clickhouse/tables'; touch '$path'; touch '$path/foreign'; touch '$path/foreign/child'; touch '$path/foreign/tree'; touch '$path/foreign/tree/leaf'; touch '$path/empty'"
create t "$path/foreign" 1 | grep -o -m1 "It has .* children: .*, not recursively"
create t "$path/empty" 1
sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase()"

echo "-- a table inside a table or inside the registry"
expect BAD_ARGUMENTS create inner "$path/empty/inner" 1
expect BAD_ARGUMENTS create inner "/clickhouse/shared_merge_tree/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX" 1
expect BAD_ARGUMENTS create inner "/clickhouse" 1
# No reservation of a refused CREATE stays behind. It would live as long as the session of the server.
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/creating'"

echo "-- a replica whose disk stores the data somewhere else"
sql "CREATE TABLE other (k UInt64) ENGINE = SharedMergeTree('$path/empty', '2') ORDER BY k
    SETTINGS disk = disk(type = 'local_blob_storage', path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}/')" |
    grep -o -m1 "has its data in the bucket"

echo "-- the object that identifies the table differs from Keeper in one field"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/empty' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/recovery/$incarnation/table')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
object="s3('$(sed -E 's|([^:])/+|\1/|g' <<< "$url")', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')"
# Without its checksum, as an older version has written it. Otherwise only the checksum would not fit.
data=$(sql "SELECT base64Encode(replaceRegexpOne(data, 'x-checksum: [0-9a-f]{32}\n$', '')) FROM $object")
function replace_object()
{
    sql "INSERT INTO FUNCTION $object SELECT $1 SETTINGS s3_truncate_on_insert = 1"
}
for change in "'shards: 16', 'shards: 32'" "'root: /clickhouse', 'root: /another'" "'T: ', 'T: /another'"; do
    sql "DETACH TABLE t"
    members=$(sql "SELECT name, value, version FROM system.zookeeper WHERE path = '$path/empty/members'")
    replace_object "replaceOne(base64Decode('$data'), $change)"
    sql "SELECT base64Encode(data) = '$data' FROM $object"
    sql "ATTACH TABLE t"
    sql "SELECT is_readonly, zookeeper_exception LIKE '%describes another table%' FROM system.replicas WHERE database = currentDatabase()"
    expect CORRUPTED_DATA create other "$path/empty" 2
    [[ "$members" == "$(sql "SELECT name, value, version FROM system.zookeeper WHERE path = '$path/empty/members'")" ]] || echo "the members have changed"
    replace_object "base64Decode('$data')"
done
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase()"

echo "-- ReplicatedMergeTree and its statements do not touch the table"
expect REPLICA_ALREADY_EXISTS sql "CREATE TABLE replicated (k UInt64) ENGINE = ReplicatedMergeTree('$path/empty', '1') ORDER BY k"
expect TABLE_WAS_NOT_DROPPED sql "SYSTEM DROP REPLICA '1' FROM ZKPATH '$path/empty'"
sql "CREATE TABLE replicated (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/replicated', '1') ORDER BY k"
expect BAD_ARGUMENTS create inner "$path/replicated" 1
expect BAD_ARGUMENTS create inner "$path/replicated/inner" 1
sql "DROP TABLE replicated SYNC"
sql "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase() AND table = 't'"

# As after a restart, a table that was attached and has not joined does not know whether the epoch of its name is its own one.
# It can also belong to a copy of the server.
echo "-- a table that has not joined is dropped, and the name has a connection: it stays"
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/empty/members' AND name = '1'")
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE t"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
copy=$(sql "SELECT replaceRegexpOne(value, 'data directory: [0-9a-f]+', 'data directory: $epoch') FROM system.zookeeper WHERE path = '$path/empty/epochs' AND name = '$epoch'")
keeper "set '$path/empty/epochs/$epoch' '$copy'"
replace_object "replaceOne(base64Decode('$data'), 'shards: 16', 'shards: 32')"
sql "ATTACH TABLE t"
sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
# It has not read its parts, so nobody knows its size, and a drop with a limit would be refused.
sql "DROP TABLE t SYNC SETTINGS max_table_size_to_drop = 0"
sql "SELECT name, value LIKE '%$epoch%' FROM system.zookeeper WHERE path = '$path/empty/members'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/empty/epochs/$epoch' AND name = 'active'"
keeper "rm '$path/empty/epochs/$epoch/active'"
replace_object "base64Decode('$data')"
create other "$path/empty" 2
sql "SYSTEM DROP REPLICA '1' FROM TABLE other"

echo "-- it has tried to join in vain, and the name has no connection: the name goes, and the table with the last one"
sql "DETACH TABLE other"
sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_request"
sql "ATTACH TABLE other"
sql "SELECT is_readonly, zookeeper_exception LIKE '%before the request to join%' FROM system.replicas WHERE database = currentDatabase() AND table = 'other'"
sql "DROP TABLE other SYNC SETTINGS max_table_size_to_drop = 0"
sql "SYSTEM DISABLE FAILPOINT smt_join_throw_before_request"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'empty'"

echo "-- the default path contains the UUID of the table"
uuid=$(sql "SELECT generateUUIDv4()")
sql "CREATE TABLE t UUID '$uuid' (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "SELECT is_readonly, position(zookeeper_path, '$uuid') > 0 FROM system.replicas WHERE database = currentDatabase()"
sql "DROP TABLE t SYNC"

echo "-- CREATE fails after the epoch was created, and is repeated"
uuid=$(sql "SELECT generateUUIDv4()")
sql "SYSTEM ENABLE FAILPOINT smt_create_table_throw_after_join"
expect FAULT_INJECTED create t "$path/repeated" 1 "$uuid"
sql "SELECT count() FROM system.tables WHERE database = currentDatabase()"
sql "SELECT name FROM system.zookeeper WHERE path = '$path/repeated/members'"
# The name must not look connected, or another table could never take it while this server runs.
sql "SELECT count() FROM system.zookeeper WHERE name = 'active' AND path IN (
    SELECT concat('$path/repeated/epochs/', name) FROM system.zookeeper WHERE path = '$path/repeated/epochs')"
create t "$path/repeated" 1 "$uuid"
sql "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase()"
sql "DROP TABLE t SYNC"

echo "-- CREATE fails after the epoch was created, but before the replica knows about it"
uuid=$(sql "SELECT generateUUIDv4()")
sql "SYSTEM ENABLE FAILPOINT smt_join_throw_before_confirmation"
expect FAULT_INJECTED create t "$path/unconfirmed" 1 "$uuid"
sql "SELECT name FROM system.zookeeper WHERE path = '$path/unconfirmed/members'"
sql "SELECT count() FROM system.zookeeper WHERE name = 'active' AND path IN (
    SELECT concat('$path/unconfirmed/epochs/', name) FROM system.zookeeper WHERE path = '$path/unconfirmed/epochs')"
create t "$path/unconfirmed" 1 "$uuid"
sql "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase()"
sql "DROP TABLE t SYNC"

echo "-- CREATE finishes an interrupted drop"
create t "$path/interrupted" 1
sql "SYSTEM ENABLE FAILPOINT smt_drop_table_throw_before_cleanup"
sql "DROP TABLE t SYNC" &
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/interrupted' AND name LIKE 'dropping-%'"
create t2 "$path/interrupted" 1
sql "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase()"
sql "SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup"
wait
echo "-- and the interrupted DROP does not touch the new table"
sql "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase()"
sql "DROP TABLE t2 SYNC"

echo "-- DROP is interrupted after the table was dropped in Keeper, and goes on by itself"
create t "$path/resumed" 1
sql "SYSTEM ENABLE FAILPOINT smt_drop_table_throw_before_cleanup"
sql "DROP TABLE t SYNC" &
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/resumed' AND name LIKE 'dropping-%'"
sql "SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup"
wait
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'resumed'"

echo "-- a database without UUIDs"
# The server warns about the deprecated engine.
$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary 1 --send_logs_level fatal -q "CREATE DATABASE ${CLICKHOUSE_DATABASE}_ordinary ENGINE = Ordinary"
expect BAD_ARGUMENTS create "${CLICKHOUSE_DATABASE}_ordinary.t" "$path/ordinary" 1
create t "$path/ordinary" 1
expect BAD_ARGUMENTS sql "RENAME TABLE t TO ${CLICKHOUSE_DATABASE}_ordinary.t"
sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase()"
sql "DROP TABLE t SYNC"
sql "DROP DATABASE ${CLICKHOUSE_DATABASE}_ordinary"

echo "-- nothing is left in Keeper"
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path/') > 0"
keeper "rm '$path/foreign/tree/leaf'; rm '$path/foreign/tree'; rm '$path/foreign/child'; rm '$path/foreign'"
