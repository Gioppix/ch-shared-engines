#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM DROP REPLICA. The style check asks for it, also if only one table is concerned
# long: waits for more than the timeout of a session

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash;
        SYSTEM DISABLE FAILPOINT smt_drop_replica_pause_before_removal;
    "
}
trap disable_failpoints EXIT

# SYSTEM DROP REPLICA if the epoch of the replica was not closed. Its process can be alive without `active`, and then others
# see only its signs of life.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

# The same as a real sign of life. The client of Keeper does not parse an empty value.
function sign_of_life()
{
    sql "INSERT INTO system.zookeeper (path, name, value) VALUES ('$path/epochs/$epoch', 'alive', '')"
}

function create()
{
    sql "CREATE TABLE r$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
}

# The names, and whether each of them still has the epoch that it had before.
function members()
{
    sql "SELECT name, position(value, '$epoch') > 0 FROM system.zookeeper WHERE path = '$path/members' ORDER BY name"
}

# The first argument is the end of the query id.
function drop_replica()
{
    local error=$3 output
    output=$($CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_$1" -q "SYSTEM DROP REPLICA '$2' FROM TABLE r1" 2>&1)
    if [[ -z $error ]]; then
        echo -n "$output"
    else
        grep -o -m1 "($error)" <<< "$output" || echo "expected $error, got: $output"
    fi
}

# The statement in the background has looked at the epoch, and waits for a change. Otherwise it ends, and shows its result.
function wait_until_observed()
{
    while kill -0 $! 2>/dev/null; do
        [[ $(sql "SELECT count() FROM system.processes WHERE query_id = '${CLICKHOUSE_DATABASE}_$1' AND ProfileEvents['ZooKeeperExists'] > 0") == 1 ]] && return
        sleep 0.1
    done
}

function waited_for_session_timeout()
{
    sql "SYSTEM FLUSH LOGS query_log"
    sql "SELECT query_duration_ms >= $timeout_ms + $timeout_ms / 3 FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND query_id = '${CLICKHOUSE_DATABASE}_$1' AND type = 'QueryFinish'"
}

create 1
create 2
create 3
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '2'")
timeout_ms=$(sql "SELECT extract(value, 'session timeout: ([0-9]+)') FROM system.zookeeper WHERE path = '$path/epochs' AND name = '$epoch'")
server=$(sql "SELECT extract(value, 'server: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '2'")
[[ $epoch =~ ^[0-9a-f]{32}$ && $timeout_ms -gt 0 && $server =~ ^[0-9a-f]{32}$ ]] || exit 1

echo "-- after a clean DETACH the epoch is closed, so there is nothing to wait for"
sql "DETACH TABLE r3"
drop_replica closed 3
waited_for_session_timeout closed
members

echo "-- the session of a process that does not come back has not ended yet"
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE r2"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
drop_replica active 2 TABLE_WAS_NOT_DROPPED
keeper "rm '$path/epochs/$epoch/active'"

echo "-- the statement can be cancelled while it waits"
drop_replica cancelled 2 QUERY_WAS_CANCELLED &
wait_until_observed cancelled
sql "KILL QUERY WHERE query_id = '${CLICKHOUSE_DATABASE}_cancelled' SYNC FORMAT Null"
wait
members

echo "-- the process was connected for a moment. Nothing but the version of the parent node shows it"
drop_replica reconnected 2 TABLE_WAS_NOT_DROPPED &
wait_until_observed reconnected
# The content is real, because the statement can read the node before it is removed again.
keeper "create '$path/epochs/$epoch/active' 'format version: 1
server: $server
'; rm '$path/epochs/$epoch/active'"
wait
members

echo "-- damage is reported as such, and nothing is removed"
keeper "set '$path/epochs/$epoch/alive' 'damaged'"
drop_replica damaged 2 CORRUPTED_DATA
sign_of_life
members

echo "-- the process gives a sign of life just before the name is removed"
# Without the name, the statement would not get to the failpoint.
[[ $(members) == *$'\n2\t1' ]] || exit 1
sql "SYSTEM ENABLE FAILPOINT smt_drop_replica_pause_before_removal"
drop_replica sign 2 TABLE_WAS_NOT_DROPPED &
sql "SYSTEM WAIT FAILPOINT smt_drop_replica_pause_before_removal PAUSE"
sign_of_life
sql "SYSTEM NOTIFY FAILPOINT smt_drop_replica_pause_before_removal"
wait
sql "SYSTEM DISABLE FAILPOINT smt_drop_replica_pause_before_removal"
members

echo "-- it is silent for long enough"
drop_replica silent 2
waited_for_session_timeout silent
members
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/closed_epochs' AND name = '$epoch'"

for i in 1 2 3; do
    [[ $i == 1 ]] || sql "ATTACH TABLE r$i"
    sql "DROP TABLE r$i SYNC"
done
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path') > 0"
