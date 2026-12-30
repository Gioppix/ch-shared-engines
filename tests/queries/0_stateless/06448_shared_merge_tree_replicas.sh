#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: SYSTEM DROP REPLICA. The style check asks for it, also if only one table is concerned
# long: waits for the timeout of a session

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_drop_replica_pause_before_removal;
    "
}
trap disable_failpoints EXIT

# Who may use the name of a replica, and what happens to a replica whose name was removed.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function create()
{
    local name=$1 replica=$2
    $CLICKHOUSE_CLIENT -q "CREATE TABLE $name (k UInt64) ENGINE = SharedMergeTree('$path/t', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache'" 2>&1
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

function replicas()
{
    sql "SELECT table, is_readonly, total_replicas, active_replicas, replaceAll(zookeeper_exception, currentDatabase(), 'default') FROM system.replicas WHERE database = currentDatabase() ORDER BY table"
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/t/members' AND name = '${1:-1}'"
}

# What a cleaner does with the epoch of a replica that is gone for too long. The nodes are written by hand.
function close_epoch()
{
    local value
    value=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/closed_epochs' LIMIT 1")
    [[ $1 =~ ^[0-9a-f]{32}$ ]] || exit 1
    keeper "create '$path/t/closed_epochs/$1' '$value'; rmr '$path/t/epochs/$1'"
}

echo "-- only a replica that is not connected can be dropped"
create r1 1
create r2 2
expect TABLE_WAS_NOT_DROPPED sql "SYSTEM DROP REPLICA '1' FROM TABLE r1"
expect TABLE_WAS_NOT_DROPPED sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "SYSTEM DROP REPLICA 'unknown' FROM TABLE r1"
replicas
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
replicas

echo "-- the name is taken again while SYSTEM DROP REPLICA runs"
create r3 3
sql "DETACH TABLE r3"
sql "SYSTEM ENABLE FAILPOINT smt_drop_replica_pause_before_removal"
expect TABLE_WAS_NOT_DROPPED sql "SYSTEM DROP REPLICA '3' FROM TABLE r1" &
sql "SYSTEM WAIT FAILPOINT smt_drop_replica_pause_before_removal PAUSE"
sql "ATTACH TABLE r3"
sql "DETACH TABLE r3"
sql "SYSTEM NOTIFY FAILPOINT smt_drop_replica_pause_before_removal"
wait
sql "SYSTEM DISABLE FAILPOINT smt_drop_replica_pause_before_removal"
sql "ATTACH TABLE r3"
sql "SELECT table, is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase() AND table = 'r3'"
sql "DROP TABLE r3 SYNC"

echo "-- the dropped replica stays readonly, and can be created again"
sql "ATTACH TABLE r2"
replicas
expect TABLE_IS_READ_ONLY sql "SELECT count() FROM r2"
sql "SELECT name, total_rows FROM system.tables WHERE database = currentDatabase() ORDER BY name"
sql "DROP TABLE r2 SYNC"
create r2 2
replicas

echo "-- the table was dropped while a replica was detached"
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "DROP TABLE r1 SYNC"
sql "ATTACH TABLE r2"
replicas

echo "-- another table at the same path"
create r1 2
sql "DETACH TABLE r2"
sql "ATTACH TABLE r2"
sql "SELECT table, is_readonly, zookeeper_exception LIKE '%belongs to another table%' FROM system.replicas WHERE database = currentDatabase() ORDER BY table"
sql "DROP TABLE r2 SYNC"
replicas
sql "DROP TABLE r1 SYNC"

echo "-- another table takes the name of a replica that is gone"
create r1 1
sql "DETACH TABLE r1"
# This server still has r1.
expect REPLICA_ALREADY_EXISTS create r2 1
# So the name has to belong to another server, which is gone.
member=$(sql "SELECT replaceRegexpOne(value, 'server: [0-9a-f]+', 'server: 5e1f0c3a9b7d4e2f8a6c0b1d3f5e7a90') FROM system.zookeeper WHERE path = '$path/t/members' AND name = '1'")
keeper "set '$path/t/members/1' '$member'"
create r2 1
replicas
sql "ATTACH TABLE r1"
sql "SELECT table, is_readonly, zookeeper_exception LIKE '%belongs to another table%' FROM system.replicas WHERE database = currentDatabase() ORDER BY table"
sql "DROP TABLE r1 SYNC"
sql "DROP TABLE r2 SYNC"

echo "-- the session ends, and the replica goes on with its epoch in the next one"
create r1 1
epoch=$(get_epoch)
session=$(sql "SELECT ephemeralOwner FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'active'")
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'active' AND ephemeralOwner != $session"
[[ $(get_epoch) == "$epoch" ]] || echo "the epoch has changed"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase()"
replicas

echo "-- the epoch of a running replica was closed, but the name still has it, so the replica joins again"
epoch=$(get_epoch)
close_epoch "$epoch"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/t/members' AND name = '1' AND position(value, '$epoch') = 0"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase()"
replicas

# Writes what the process of a copied server, with the same UUIDs, would write if it took the name of r1.
function copy_takes_name()
{
    local epoch record position active member
    epoch=$(get_epoch)
    # Use a real join so the epoch and its persistent children have the same creation zxid.
    create r_shadow 3
    other=$(get_epoch 3)
    [[ $other =~ ^[0-9a-f]{32}$ ]] || exit 1
    keeper "rm '$path/t/members/3'"
    sql "DROP TABLE r_shadow SYNC"
    [[ $(sql "SELECT count() = 2 AND countIf(name = 'alive' AND value = '' AND ephemeralOwner = 0) = 1
        AND countIf(name = 'position') = 1 AND uniqExact(czxid) = 1
        FROM system.zookeeper WHERE path = '$path/t/epochs/$other'") == 1 ]] || echo "unexpected epoch children"
    record=$(sql "SELECT replaceRegexpOne(replaceRegexpOne(value, 'host: [^\\n]*', 'host: another-host'), 'data directory: [0-9a-f]+', 'data directory: $other') FROM system.zookeeper WHERE path = '$path/t/epochs' AND name = '$epoch'")
    position=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'position'")
    active=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'active'")
    member=$(sql "SELECT replaceOne(value, '$epoch', '$other') FROM system.zookeeper WHERE path = '$path/t/members' AND name = '1'")
    keeper "set '$path/t/epochs/$other' '$record'; set '$path/t/epochs/$other/position' '$position'; create '$path/t/epochs/$other/active' '$active'; set '$path/t/members/1' '$member'"
    close_epoch "$epoch"
    wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%taken by another process%on the host another-host%' FROM system.replicas WHERE database = currentDatabase()"
}

echo "-- a copy of the server has taken the name, so the replica does not take it back"
copy_takes_name
[[ $(get_epoch) == "$other" ]] || echo "the replica has taken the name back"
echo "-- after a restart it does as soon as the copy has ended"
sql "DETACH TABLE r1"
sql "ATTACH TABLE r1"
sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase()"
keeper "rm '$path/t/epochs/$other/active'"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase()"
replicas

echo "-- if the table is dropped where the name was lost, it stays for the copy"
copy_takes_name
sql "DROP TABLE r1 SYNC"
[[ $(get_epoch) == "$other" ]] || echo "the name of the copy is gone"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/t/epochs/$other' AND name = 'active'"
create r2 2
replicas
keeper "rm '$path/t/epochs/$other/active'"
sql "SYSTEM DROP REPLICA '1' FROM TABLE r2"
replicas
sql "DROP TABLE r2 SYNC"

echo "-- an epoch belongs to no name: the drop names it and does not wait, and the server goes on when it is removed"
create r1 1
orphan=$(sql "SELECT lower(hex(generateUUIDv4()))")
keeper "create '$path/t/epochs/$orphan' 'orphan'"
output=$(sql "DROP TABLE r1 SYNC")
[[ $output == *"$orphan"*"(CORRUPTED_DATA)"* ]] && echo "the epoch is named" || echo "$output"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/t/members' AND name = '1'"
keeper "rm '$path/t/epochs/$orphan'"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path' AND name = 't'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 't'"

echo "-- all replicas are dropped at the same time"
for _ in {1..5}; do
    for i in 1 2 3; do create "r$i" "$i" & done
    wait
    sql "SELECT count(), sum(is_readonly), min(total_replicas) FROM system.replicas WHERE database = currentDatabase()"
    for i in 1 2 3; do sql "DROP TABLE r$i SYNC" & done
    wait
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 't'"
done
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path/') > 0"
