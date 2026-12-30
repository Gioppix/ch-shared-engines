#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER
# long: waits for more than the timeout of a session

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash;
        SYSTEM DISABLE FAILPOINT smt_join_lose_reply;
        SYSTEM DISABLE FAILPOINT smt_join_out_of_memory;
        SYSTEM DISABLE FAILPOINT smt_session_pause;
    "
}
trap disable_failpoints EXIT

# How a server finds out whether the process that has used the name of a replica before is still alive.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT "${@:2}" -q "$1" 2>&1
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

function expect()
{
    local error=$1 output
    # Otherwise an insert waits if the replica is readonly for a moment only.
    output=$(sql "$2" --insert_keeper_max_retries 0)
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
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

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

function insert()
{
    sql "INSERT INTO $1 SELECT number FROM numbers(100)"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '1'"
}

# How many epochs are open, and whether the one of the replica is connected.
function epochs()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/$1/epochs'"
    sql "SELECT countIf(name = 'active') FROM system.zookeeper WHERE path IN (SELECT concat('$path/$1/epochs/', name) FROM system.zookeeper WHERE path = '$path/$1/epochs')"
}

function attach()
{
    # Not possible while the last query still holds the table.
    for _ in {1..300}; do
        sql "ATTACH TABLE $1" | grep -q TABLE_ALREADY_EXISTS || break
        sleep 0.1
    done
}

# Leaves in Keeper what a process leaves that does not come back. The session of this server goes on, so `active` stays too.
function crash()
{
    sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
    sql "DETACH TABLE $1"
    sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
}

# The same, but on another machine, or by a copy of this server. Both UUIDs are the same.
function crash_elsewhere()
{
    local epoch record
    crash "$1"
    epoch=$(get_epoch "$1")
    record=$(sql "SELECT replaceRegexpOne(replaceRegexpOne(value, 'data directory: [0-9a-f]+', 'data directory: $epoch'), 'host: [^\\n]*', 'host: another-host')
        FROM system.zookeeper WHERE path = '$path/$1/epochs' AND name = '$epoch'")
    keeper "set '$path/$1/epochs/$epoch' '$record'"
    [[ $2 == connected ]] || keeper "rm '$path/$1/epochs/$epoch/active'"
}

echo "-- a clean DETACH closes the epoch"
create t
insert t
sql "DETACH TABLE t"
epochs t
sql "ATTACH TABLE t"
sql "SELECT count() FROM t"

echo "-- not while a query reads the table: the open epoch keeps its parts"
epoch=$(get_epoch t)
query_id="${CLICKHOUSE_DATABASE}_reader"
$CLICKHOUSE_CLIENT --query_id "$query_id" --function_sleep_max_microseconds_per_block 0 -q "SELECT sleepEachRow(10) FROM t FORMAT Null" > /dev/null 2>&1 &
wait_for "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND ProfileEvents['SelectedParts'] = 1"
sql "DETACH TABLE t"
epochs t
sql "KILL QUERY WHERE query_id = '$query_id' SYNC FORMAT Null"
wait
attach t
sql "SELECT count() FROM t"
[[ $(get_epoch t) != "$epoch" ]] || echo "the epoch is the same"

echo "-- whoever had the same data directory before has ended, so the next process does not wait"
crash t
epochs t
sql "ATTACH TABLE t"
sql "SELECT count() FROM t"
epochs t

echo "-- while Keeper has no memory for a new epoch, the replica shows that it is alive"
epoch=$(get_epoch t)
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'alive' AND version > 0"
sql "SELECT count() FROM t"
expect TABLE_IS_READ_ONLY "INSERT INTO t VALUES (1)"
# Another table of this server does not get the name. One of another server waits for the next sign, see `test_shared_merge_tree/test.py`.
sql "CREATE TABLE other (k UInt64) ENGINE = SharedMergeTree('$path/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'" |
    grep -o "which this server still has" | head -n 1
[[ $(get_epoch t) == "$epoch" ]] || echo "the epoch has changed"
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "INSERT INTO t VALUES (1)"

echo "-- also for a new epoch if it did not get the reply that creates it"
# The failpoints below work for all tables of the server, and the ones of other tests have to join again, too.
wait_for "SELECT count() = 0 FROM system.replicas WHERE zookeeper_exception LIKE '%for lack of memory%' OR zookeeper_exception LIKE '%has expired%'"
sql "DETACH TABLE t"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
sql "SYSTEM ENABLE FAILPOINT smt_join_lose_reply"
sql "ATTACH TABLE t" &
sql "SYSTEM WAIT FAILPOINT smt_session_pause PAUSE"
sql "SYSTEM NOTIFY FAILPOINT smt_session_pause"
wait
sql "SYSTEM WAIT FAILPOINT smt_session_pause PAUSE"
epoch=$(get_epoch t)
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/t/epochs/$epoch' AND name = 'alive' AND version > 0"
[[ $(get_epoch t) == "$epoch" ]] || echo "the epoch has changed"
expect TABLE_IS_READ_ONLY "SELECT count() FROM t"
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "SELECT count() FROM t"
epochs t

tables="silent returned connected drop_silent drop_returned"
for table in $tables; do create $table; done
# This version does not delete the objects of the parts of a dropped table, so the others have none.
for table in silent returned connected; do insert $table; done
for table in $tables; do
    if [[ $table == connected ]]; then crash_elsewhere $table connected; else crash_elsewhere $table; fi
done

echo "-- a process in another data directory can be alive"
for table in $tables; do sql "ATTACH TABLE $table"; done
sql "SELECT table, is_readonly, countSubstrings(zookeeper_exception, 'cannot tell whether its process has ended')
    FROM system.replicas WHERE database = currentDatabase() AND table != 't' ORDER BY table"
expect TABLE_IS_READ_ONLY "SELECT count() FROM silent"
# They have not read their parts, so nobody knows their size, and a drop with a limit would be refused.
for table in drop_silent drop_returned; do sql "DROP TABLE $table SYNC SETTINGS max_table_size_to_drop = 0" & done
# It was connected for a moment. Nothing but the version of the parent node shows it. The replicas do not look while the node is there,
# because then they would begin to observe again when it is gone, and tell the reason below only for a moment. A replica that is
# looking just now can still see it, so it needs a valid value.
value=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/connected/epochs/$(get_epoch connected)' AND name = 'active'")
[[ -n $value ]] || echo "there is no value"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
for table in returned drop_returned; do
    active="$path/$table/epochs/$(get_epoch $table)/active"
    keeper "create '$active' '$value'; rm '$active'"
done
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"

echo "-- a process that is connected, or was in the meantime, keeps the name"
wait_for "SELECT count() = 2 FROM system.replicas WHERE database = currentDatabase() AND table IN ('returned', 'connected')
    AND is_readonly AND zookeeper_exception LIKE '%in use by another process%on the host another-host%'"
keeper "rm '$path/connected/epochs/$(get_epoch connected)/active'"

echo "-- if it has ended, the replica joins, without a statement"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'silent'"
sql "SELECT count() FROM silent"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'connected'"
sql "SELECT count() FROM connected"

echo "-- a table is dropped only for a process that has ended"
wait
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'drop_silent'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/drop_returned/members' AND name = '1'"
