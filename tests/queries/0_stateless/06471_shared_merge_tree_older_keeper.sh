#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_session_pause;
        SYSTEM DISABLE FAILPOINT smt_updater_pause;
    "
}
trap disable_failpoints EXIT

# Keeper was restored from a snapshot in which the replica has an earlier epoch. The replica must not join as if nothing had
# happened, because then nobody would notice that inserts are missing which were acknowledged. The nodes are changed by hand.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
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

function wait_for_reason()
{
    wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%has lost writes%$2%' FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

function wait_until_writable()
{
    wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

function create()
{
    # The cleaner must not remove entries of the log that the test looks at. `06610_shared_merge_tree_recovery_insert_with_older_keeper` is
    # about a table with recovery: that one also compares Keeper with the object storage.
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$2', '$3') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '$2'"
}

# Another open epoch of the same process. It is taken from a real join, because its nodes must belong together.
function prepare_earlier_epoch()
{
    epoch=$(get_epoch "$1" 1)
    create shadow "$1" 2
    earlier=$(get_epoch "$1" 2)
    [[ $epoch =~ ^[0-9a-f]{32}$ && $earlier =~ ^[0-9a-f]{32}$ ]] || exit 1
    keeper "rm '$path/$1/members/2'"
    sql "DROP TABLE shadow SYNC"
}

# The name gets the earlier epoch, and the last one disappears. The replica does not look at Keeper until the failpoint is
# switched off.
function restore_earlier_epoch()
{
    local record member
    record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/$1/epochs' AND name = '$epoch'")
    member=$(sql "SELECT replaceOne(value, '$epoch', '$earlier') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '1'")
    sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
    keeper "set '$path/$1/epochs/$earlier' '$record'; set '$path/$1/members/1' '$member'; rmr '$path/$1/epochs/$epoch'"
}

function prove_that_epoch_was_closed()
{
    local proof
    proof=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/$1/closed_epochs' LIMIT 1")
    keeper "create '$path/$1/closed_epochs/$epoch' '$proof'"
}

function get_last_entry()
{
    sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/$1/log'"
}

create t t 1
sql "INSERT INTO t VALUES (1)"

echo "-- Keeper does not know the last epoch"
prepare_earlier_epoch t
restore_earlier_epoch t
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_reason t "does not know the last epoch $epoch"
expect TABLE_IS_READ_ONLY "INSERT INTO t VALUES (100)"
expect TABLE_IS_READ_ONLY "SELECT count() FROM t"
echo "-- the epoch is open again although it was gone"
keeper "create '$path/t/epochs/$epoch' 'again'"
wait_for_reason t "The last epoch $epoch of this replica was closed, and now it is open again"
keeper "rm '$path/t/epochs/$epoch'"
echo "-- Keeper knows again that it was closed, so the replica goes on"
prove_that_epoch_was_closed t
wait_until_writable t
sql "SELECT count() FROM t"

echo "-- the epoch was closed after Keeper was restored, and the number of an acknowledged insert was given out again"
prepare_earlier_epoch t
# The replica has not applied this insert when its epoch ends. It only knows that Keeper has confirmed it.
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "INSERT INTO t VALUES (2)"
entry=$(get_last_entry t)
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/log' AND name = '$entry'")
# Any other entry will do, but it must be a valid one.
another=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/t/log' ORDER BY name DESC LIMIT 1 OFFSET 1")
[[ $another != "$record" ]] || echo "the entry is the same"
restore_earlier_epoch t
prove_that_epoch_was_closed t
keeper "set '$path/t/log/$entry' '$another'"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_reason t "The log entry % was % and is % now"
expect TABLE_IS_READ_ONLY "INSERT INTO t VALUES (100)"
expect TABLE_IS_READ_ONLY "SELECT count() FROM t"
keeper "set '$path/t/log/$entry' '$record'"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
wait_until_writable t
sql "INSERT INTO t VALUES (3)"
sql "SELECT count() FROM t"

echo "-- the same, but the log ends before this number"
# An entry cannot be created again by hand, because the next one would not get the next number. So this table is dropped.
create short short 1
sql "DETACH TABLE short"
sql "ATTACH TABLE short"
prepare_earlier_epoch short
restore_earlier_epoch short
prove_that_epoch_was_closed short
keeper "rm '$path/short/log/$(get_last_entry short)'"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_reason short "The log ends with the entry % were confirmed"
expect TABLE_IS_READ_ONLY "SELECT count() FROM short"
sql "DROP TABLE short SYNC"

echo "-- the epoch was closed, and then others have trimmed the entry that the replica has applied last. Nothing is missing"
create trimmed trimmed 1
sql "DETACH TABLE trimmed"
sql "ATTACH TABLE trimmed"
epoch=$(get_epoch trimmed 1)
entry=$(get_last_entry trimmed)
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/trimmed/log' AND name = '$entry'")
next=$(printf 'log-%010d' $((10#${entry#log-} + 1)))
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
prove_that_epoch_was_closed trimmed
keeper "rmr '$path/trimmed/epochs/$epoch'; create '$path/trimmed/log/$next' '$record'"
for name in $(sql "SELECT name FROM system.zookeeper WHERE path = '$path/trimmed/log' AND name <= '$entry'"); do keeper "rm '$path/trimmed/log/$name'"; done
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
# The replica looks writable until it has noticed that its epoch is closed.
wait_for "SELECT extract(value, 'epoch: ([0-9a-f]*)') != '$epoch' FROM system.zookeeper WHERE path = '$path/trimmed/members' AND name = '1'"
wait_until_writable trimmed
sql "DROP TABLE trimmed SYNC"

echo "-- Keeper was restored from a snapshot from before the replica was created. Nobody has removed its name"
create young young 1
epoch=$(get_epoch young 1)
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
keeper "rm '$path/young/members/1'; rmr '$path/young/epochs/$epoch'"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_reason young "does not know the last epoch $epoch"
echo "-- somebody has removed it"
prove_that_epoch_was_closed young
wait_for "SELECT is_readonly AND zookeeper_exception LIKE '%The name 1 was removed from the table%' FROM system.replicas WHERE database = currentDatabase() AND table = 'young'"
# The last replica also drops the table in Keeper, but this one has no name any more.
create young2 young 1
sql "DROP TABLE young SYNC"
sql "DROP TABLE young2 SYNC"
