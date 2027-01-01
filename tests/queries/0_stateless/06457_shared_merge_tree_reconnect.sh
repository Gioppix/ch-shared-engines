#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER
# long: a replica writes its position every 30 to 60 seconds

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_join_lose_reply;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
        SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime;
        SYSTEM DISABLE FAILPOINT smt_session_pause;
    "
}
trap disable_failpoints EXIT

# The end of the session in Keeper does not end the epoch of a replica: it goes on in the next session.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

# Without deduplication. An entry of the log that is put back by hand is newer than the next one, and the audit compares the tokens
# with the order of the entries.
function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --deduplicate_insert disable -q "$1" 2>&1
}

function expect()
{
    local error=$1 output
    output=$(sql "$2")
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

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'"
}

function reconnect()
{
    local owner
    owner=$(sql "SELECT ephemeralOwner FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'active'")
    sql "SYSTEM RECONNECT ZOOKEEPER"
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'active' AND ephemeralOwner != $owner"
}

# A replica looks writable until it has noticed that its session is gone. Only an answer of Keeper proves that it has a new one.
function sync()
{
    local output
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        output=$(sql "SYSTEM SYNC REPLICA t") && return
        sleep 0.1
    done
    echo "timeout: $output"
}

function wait_until_writable()
{
    wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
}

# An attempt whose reply was lost together with the session leaves its objects to a sweep. It takes them only when the position of the replica
# says that the attempt has failed, and that is written with a delay.
function sweep()
{
    local start end=$((SECONDS + 120))
    start=$(sql "SELECT now64(6)")
    sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
    while ((SECONDS < end)); do
        sql "SYSTEM START CLEANUP $1; SYSTEM FLUSH LOGS text_log"
        [[ $(sql "SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time_microseconds >= '$start'
            AND position(logger_name, '$CLICKHOUSE_DATABASE.$1 ') > 0 AND message LIKE 'The sweep has deleted the objects of 1 parts%'") == 1 ]] && break
        sleep 0.5
    done
    ((SECONDS < end)) || echo "timeout: no sweep has deleted the objects"
    sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"
}

# The cleaner must not remove entries of the log that the test looks at. With recovery, the object storage would get the log as it is at any
# moment, and the test changes it by hand.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
epoch=$(get_epoch)
sql "INSERT INTO t VALUES (1)"

echo "-- an insert that has begun in the last session is committed in the next one"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit"
sql "INSERT INTO t VALUES (2)" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE"
reconnect
wait_until_writable
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
wait
sql "SELECT k FROM t ORDER BY k"

echo "-- commits whose outcome is unknown at the end of a session are resolved in the next one"
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
expect UNKNOWN_STATUS_OF_INSERT "INSERT INTO t VALUES (3)"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
expect UNKNOWN_STATUS_OF_INSERT "INSERT INTO t VALUES (4)"
reconnect
wait_until_writable
sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
# As long as an outcome is unknown, the replica holds back its position.
wait_for "SELECT extract(value, 'applied: ([0-9-]*)') = (SELECT toString(toUInt64(max(substring(name, 5)))) FROM system.zookeeper WHERE path = '$path/log')
    FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'"
sql "SELECT k FROM t ORDER BY k"

echo "-- Keeper was restored from an older snapshot and has given out the numbers of lost entries again"
last=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' AND name = '$last'")
# Any other entry will do, but it must be a valid one.
changed=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' ORDER BY name DESC LIMIT 1 OFFSET 1")
[[ $changed != "$record" ]] || echo "the entry is the same"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/log/$last' '$changed'"
reconnect
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%The log entry % was % and is % now%'
    FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
expect TABLE_IS_READ_ONLY "INSERT INTO t VALUES (5)"
sql "SELECT count() FROM t"

echo "-- as soon as Keeper has its data again, the replica goes on"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/log/$last' '$record'"
wait_until_writable
sql "INSERT INTO t VALUES (6)"
sql "SELECT k FROM t ORDER BY k"

echo "-- a replica never closes the epoch whose parts it shows. Otherwise it could show them for long after it has lost a reply"
sql "SYSTEM ENABLE FAILPOINT smt_join_lose_reply"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM WAIT FAILPOINT smt_session_pause PAUSE"
# The replica looks at Keeper once, and then not again, as if Keeper was gone.
sql "SYSTEM NOTIFY FAILPOINT smt_session_pause"
wait_until_writable
sql "SELECT count() FROM t"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/epochs' AND name = '$epoch'"
sql "SYSTEM DISABLE FAILPOINT smt_join_lose_reply"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
sync
[[ $(get_epoch) == "$epoch" ]] || echo "the epoch has changed"

echo "-- if an entry is missing in the log, nobody can ever tell the outcome. The position does not wait for it"
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
expect UNKNOWN_STATUS_OF_INSERT "INSERT INTO t VALUES (7)"
missing=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' AND name = '$missing'")
sql "INSERT INTO t VALUES (8)"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/log/$missing'"
sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
wait_for "SELECT extract(value, 'applied: ([0-9-]*)') = (SELECT toString(toUInt64(max(substring(name, 5)))) FROM system.zookeeper WHERE path = '$path/log')
    FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'"
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/log/$missing' '$record'"
sql "SELECT k FROM t ORDER BY k"

echo "-- a replica that has found lost writes does not close its epoch, because this would make the loss final"
last=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' AND name = '$last'")
changed=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/log' ORDER BY name DESC LIMIT 1 OFFSET 1")
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/log/$last' '$changed'"
reconnect
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%has lost writes%'
    FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "DETACH TABLE t"
sql "SELECT name = '$epoch' FROM system.zookeeper WHERE path = '$path/epochs'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'active'"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/log/$last' '$record'"
sql "ATTACH TABLE t"
wait_until_writable
sql "SELECT count() FROM t"

# The insert of 3 was refused only in the next session. The audit after the test finds its object, if it is still there.
sweep t
