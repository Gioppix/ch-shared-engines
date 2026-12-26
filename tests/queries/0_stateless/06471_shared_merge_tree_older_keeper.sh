#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_session_pause;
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
    grep -o "($error)" <<< "$output" | head -n 1 | grep . || echo "expected $error, got: $output"
}

function wait_for()
{
    for _ in {1..600}; do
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
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$2', '$3') ORDER BY k SETTINGS storage_policy = 's3_cache'"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '$2'"
}

# The name gets another open epoch of the same process, and the last one disappears. The other one is taken from a real join,
# because its nodes must belong together. Afterwards the replica does not look at Keeper until the failpoint is switched off.
function restore_earlier_epoch()
{
    local earlier record member
    epoch=$(get_epoch "$1" 1)
    create shadow "$1" 2
    earlier=$(get_epoch "$1" 2)
    [[ $epoch =~ ^[0-9a-f]{32}$ && $earlier =~ ^[0-9a-f]{32}$ ]] || exit 1
    keeper "rm '$path/$1/members/2'"
    sql "DROP TABLE shadow SYNC"
    record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/$1/epochs' AND name = '$epoch'")
    member=$(sql "SELECT replaceOne(value, '$epoch', '$earlier') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '1'")
    # Not before: CREATE TABLE waits until the replica has looked at Keeper.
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
restore_earlier_epoch t
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_reason t "does not know the last epoch $epoch"
expect TABLE_IS_READ_ONLY "INSERT INTO t VALUES (100)"
expect TABLE_IS_READ_ONLY "SELECT count() FROM t"
echo "-- it knows it again, so the replica goes on"
prove_that_epoch_was_closed t
wait_until_writable t
sql "INSERT INTO t VALUES (2)"
sql "SELECT count() FROM t"

echo "-- the epoch was closed after Keeper was restored, and the number of an acknowledged insert was given out again"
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
wait_until_writable t
sql "INSERT INTO t VALUES (3)"
sql "SELECT count() FROM t"

echo "-- the same, but the log ends before this number"
# An entry cannot be created again by hand, because the next one would not get the next number. So this table is dropped.
create short short 1
sql "DETACH TABLE short"
sql "ATTACH TABLE short"
restore_earlier_epoch short
prove_that_epoch_was_closed short
keeper "rm '$path/short/log/$(get_last_entry short)'"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for_reason short "The log ends with the entry % were confirmed"
expect TABLE_IS_READ_ONLY "SELECT count() FROM short"
sql "DROP TABLE short SYNC"
