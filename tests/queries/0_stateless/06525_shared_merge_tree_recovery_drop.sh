#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_end; SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup;
    SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"' EXIT

# When the last replica of a table with recovery is dropped, the object storage gets the rest of the log and the end of the table, before
# anything is removed from Keeper.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# With such a long period, no delta is written by itself. Only the `CREATE` of a second replica writes one.
function create()
{
    sql "CREATE TABLE $1_$2 (k UInt64) ENGINE = SharedMergeTree('$root/$1', '$2') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            shared_merge_tree_recovery_period_seconds = 10000"
}

function get_prefix()
{
    local location
    location=$(sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'), '/', extract(value, 'prefix: ([^\n]*)'))
        FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$1' FORMAT TSV")
    sed -E 's|([^:])/+|\1/|g; s|/+$||' <<< "$location"
}

function get_incarnation()
{
    sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$root/$1' AND name LIKE 'table-%'"
}

function read_object()
{
    sql "SELECT * FROM s3('$prefix/$1', 'clickhouse', 'clickhouse', 'LineAsString', 'x String')"
}

function delete_object()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$prefix/$1"
}

function count_objects()
{
    sql "SELECT count() FROM s3('$prefix/$1', 'clickhouse', 'clickhouse', 'One')"
}

echo "-- the last replica writes the entries of the log"
create a 1
create a 2
incarnation=$(get_incarnation a)
prefix=$(get_prefix "$incarnation")
sql "SELECT x = 'path: $root/a' FROM s3('$prefix/recovery_index/*/$incarnation', 'clickhouse', 'clickhouse', 'LineAsString', 'x String') WHERE x LIKE 'path: %'"
# The end of an epoch and a join do not wait for the period, so without this a replica could write them before the `DROP`.
sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
sql "DETACH TABLE a_1; ATTACH TABLE a_1"
sql "DROP TABLE a_1 SYNC"
last=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$root/a/log'")
echo "$(count_objects "recovery/$incarnation/delta-*") $(count_objects "recovery/$incarnation/end*")"
sql "DROP TABLE a_2 SYNC"
sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
echo "$(count_objects "recovery/$incarnation/delta-*") $(count_objects "recovery/$incarnation/end*")"
[[ "$last" -gt 0 ]] || echo "the log has no entries"
read_object "recovery/$incarnation/delta-*" | grep -xF "to: $last" | sed "s/$last/the last entry before the drop/"
read_object "recovery/$incarnation/end" | grep "decision"
sql "SELECT count() FROM system.zookeeper WHERE path = '$root' AND name = 'a'"

echo "-- a drop that was interrupted is finished by the next CREATE, which writes the end first"
create b 1
incarnation=$(get_incarnation b)
function get_node()
{
    sql "SELECT value FROM system.zookeeper WHERE path = '$root/b${2:-}' AND name = '$1'"
}
older=$(get_node recovery)
sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
sql "DETACH TABLE b_1; ATTACH TABLE b_1"
sql "SYSTEM ENABLE FAILPOINT smt_drop_table_throw_before_end"
sql "DROP TABLE b_1 SYNC" &
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$root/b' AND name LIKE 'dropping-%'"
sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
create b 2 | grep -oF "Injected failure before the end of the dropped table" | head -n 1
# Not on another disk: the end has to be where the objects are.
sql "CREATE TABLE b_3 (k UInt64) ENGINE = SharedMergeTree('$root/b', '3') ORDER BY k
    SETTINGS shared_merge_tree_recovery_period_seconds = 0, disk = disk(type = 'local_blob_storage', path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}/')" |
    grep -oE "while finishing the drop of the previous table|has its data in the bucket|\([A-Z_]{4,}\)" | sort -u
echo "$(count_objects "recovery/$incarnation/delta-*") $(count_objects "recovery/$incarnation/end*")"
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/b' AND name LIKE 'dropping-%'"
# Keeper can have started with an older copy of its data. Others can have the table then, so there is no end. The DROP is repeated all the time,
# so what it sees between two changes of the nodes must not look complete.
function refuse_older()
{
    echo "$1"
    create b 2 | grep -oE "is newer in the object storage than in Keeper|\([A-Z_]{4,}\)" | sort -u
}
recovery=$(get_node recovery)
# The entry after it is the one of the `DROP` itself. An older copy has neither of them.
last=log-$(printf %010d "$(sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root/b' AND name = 'recovery'")")
own=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$root/b/log'")
[[ "$own" > "$last" ]] || echo "unexpected entries: $last, $own"
entry=$(get_node "$last" /log)
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/b/log/$own'; rm '$root/b/log/$last'; set '$root/b/recovery' '$older'"
refuse_older "the last entry is missing"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$root/b/recovery' '$(sed -E 's/id: [0-9a-f]{32}/id: 00000000000000000000000000000000/' <<< "$older")'; create '$root/b/log/$last' '$entry'"
refuse_older "another entry at the position"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$root/b/recovery' '$recovery'"
delta=$(sql "SELECT _file FROM s3('$prefix/recovery/$incarnation/delta-*', 'clickhouse', 'clickhouse', 'One')")
position=$(sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root/b' AND name = 'recovery'")
newer="recovery/$incarnation/${delta%-*}-$(printf '%020d' "$position")"
sql "INSERT INTO FUNCTION s3('$prefix/$newer', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SELECT x FROM s3('$prefix/recovery/$incarnation/$delta', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')"
refuse_older "a delta after the last entry"
delete_object "$newer"
sql "SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_end"
create b 2
wait
echo "$(count_objects "recovery/$incarnation/delta-*") $(count_objects "recovery/$incarnation/end*")"
sql "SELECT count(), sum(is_readonly) FROM system.replicas WHERE database = currentDatabase()"
sql "DROP TABLE b_2 SYNC"

echo "-- the object that identifies the table is missing: the drop ends with the reason, and goes on when the object is there"
create d 1
incarnation=$(get_incarnation d)
content=$(sql "SELECT base64Encode(x) FROM s3('$prefix/recovery/$incarnation/table', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')")
delete_object "recovery/$incarnation/table"
sql "DROP TABLE d_1 SYNC" | grep -oE "/table of the table at|\([A-Z_]{4,}\)" | sort -u
echo "$(count_objects "recovery/$incarnation/delta-*") $(count_objects "recovery/$incarnation/end*")"
sql "INSERT INTO FUNCTION s3('$prefix/recovery/$incarnation/table', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT base64Decode('$content')"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$root' AND name = 'd'"
echo "$(count_objects "recovery/$incarnation/end*")"

echo "-- the same if the state of the table cannot be read, because then nobody knows whether Keeper has everything"
create e 1
incarnation=$(get_incarnation e)
start=$(sql "SELECT _file FROM s3('$prefix/recovery/$incarnation/start-*', 'clickhouse', 'clickhouse', 'One')")
content=$(sql "SELECT base64Encode(x) FROM s3('$prefix/recovery/$incarnation/$start', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')")
delete_object "recovery/$incarnation/$start"
sql "DROP TABLE e_1 SYNC" | grep -oE "it is not known whether there are others|\([A-Z_]{4,}\)" | sort -u
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/e' AND name LIKE 'dropping-%'"
sql "INSERT INTO FUNCTION s3('$prefix/recovery/$incarnation/$start', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String') SELECT base64Decode('$content')"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$root' AND name = 'e'"
count_objects "recovery/$incarnation/end*"

function write_successor()
{
    sql "INSERT INTO FUNCTION s3('$prefix/recovery/$incarnation/end', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
        SELECT 'format version: 1\ndecision: successor\nroot id: $(printf 'a%.0s' {1..32})\nsuccessor: $(printf 'b%.0s' {1..32})\n'"
}
echo "-- the table was recovered in another place before the drop: only the local table goes"
create f 1
sql "INSERT INTO f_1 VALUES (1)"
incarnation=$(get_incarnation f)
write_successor
sql "DROP TABLE f_1 SYNC"
sql "SELECT count(), countIf(name LIKE 'dropping-%') FROM system.zookeeper
    WHERE path = '$root/f' AND (name LIKE 'dropping-%' OR name LIKE 'table-%' OR name IN ('log', 'recovery'))"
delete_object "recovery/$incarnation/end"
create f 2
sql "SELECT k FROM f_2"
sql "SYSTEM DROP REPLICA '1' FROM TABLE f_2"

echo "-- the table was recovered in another place, so its nodes and objects stay"
create c 1
incarnation=$(get_incarnation c)
# Between the beginning of the drop and its first look at the object storage.
sql "SYSTEM ENABLE FAILPOINT smt_drop_table_throw_before_cleanup"
sql "DROP TABLE c_1 SYNC" &
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$root/c' AND name LIKE 'dropping-%'"
write_successor
sql "SYSTEM DISABLE FAILPOINT smt_drop_table_throw_before_cleanup"
wait
sql "SELECT count() FROM system.zookeeper WHERE path = '$root/c' AND (name LIKE 'dropping-%' OR name IN ('log', 'recovery'))"
# The end was there first. Then the deltas can be deleted already, and nobody would delete another one.
count_objects "recovery/$incarnation/delta-*"
create c 2 | grep -oE "was recovered in another place, so its nodes stay here|\([A-Z_]{4,}\)" | sort -u
sql "SELECT count() FROM system.tables WHERE database = currentDatabase()"
# The audit does not know such a table yet.
delete_object "recovery/$incarnation/end"
create c 2
sql "DROP TABLE c_2 SYNC"
# This one stays for the audit.
sql "SELECT name FROM system.zookeeper WHERE path = '$root'"
