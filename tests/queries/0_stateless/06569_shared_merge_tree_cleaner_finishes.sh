#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: waits several times for the cleaner

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A cleaner asks Keeper only if something waits. So it must not forget what is left after a round that has ended early or could not read an entry.
# Nothing is inserted afterwards that would remind it, and there is no sweep.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function clean_up()
{
    for name in smt_cleaner_pause_after_entry smt_backup_pause_before_open smt_disconnect_like_crash smt_join_out_of_memory; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    sql "SYSTEM START CLEANUP"
}
trap clean_up EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    until [[ $(sql "$1") == 1 ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.2
    done
}

function create()
{
    sql "CREATE TABLE $1_$2 (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$2') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0, shared_merge_tree_sweep_period = 0,
            shared_merge_tree_dropped_parts_lifetime = 0, shared_merge_tree_inactive_replica_cutoff_seconds = 1,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1$3"
}

function count_retired() { sql "SELECT count() FROM system.zookeeper WHERE path = '$path/retired'"; }
function count_entries() { sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log'"; }
function get_epoch() { sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'"; }
# 0 if there was none yet.
function get_round() { sql "SELECT max(mzxid) FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"; }

# A complete round of the replica $1.
function clean()
{
    local before
    before=$(get_round)
    sql "SYSTEM START CLEANUP $1"
    wait_for "SELECT mzxid > $before FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
}

# A round of the only replica of the table $1 stops after it has released the last reference to a part, whose objects are still there.
function release()
{
    path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$1"
    create "$1" 1
    # The attached part uses the object of the old one, whose record stays in `retired`.
    sql "INSERT INTO $1_1 SELECT 1, number FROM numbers(10)"
    sql "ALTER TABLE $1_1 DETACH PARTITION 1"
    sql "ALTER TABLE $1_1 ATTACH PARTITION 1"
    # Everything older has to go first. Otherwise the round below stops before it removes the dropped part, and what waits leads to a new one.
    # That takes until the recovery has written these entries. In a release build, 30 rounds are over before that.
    local end=$((SECONDS + 90))
    until [[ $(count_retired) == 1 && $(count_entries) == 1 ]] || ((SECONDS >= end)); do
        clean "$1_1"
    done
    count_retired
    count_entries
    sql "SYSTEM STOP CLEANUP $1_1"
    sql "ALTER TABLE $1_1 DROP PARTITION 1"
    sql "INSERT INTO $1_1 VALUES (2, 2)"
    sql "SYSTEM ENABLE FAILPOINT smt_cleaner_pause_after_entry"
    sql "SYSTEM START CLEANUP $1_1"
    sql "SYSTEM WAIT FAILPOINT smt_cleaner_pause_after_entry PAUSE"
    count_retired
}

# The failpoint stops the first cleaner that comes there, also the one of a table that another test has left. Tables that are created later are
# not stopped by this.
sql "SYSTEM STOP CLEANUP"

echo "-- a round loses its lease"
release lease
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/cleaner'"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_entry"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/retired'"
count_retired
# It must not come to the failpoint of the next part.
sql "SYSTEM STOP CLEANUP lease_1"

echo "-- a round loses its session, and the next ones have none"
release session
epoch=$(get_epoch)
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'session_1'"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_entry"
# There is a run in each second.
sleep 4
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'session_1'"
[[ $(get_epoch) == "$epoch" ]] || echo "the epoch has changed"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/retired'"
count_retired

echo "-- a replica joins and cannot read the newest entry, and the one that uses its parts is lost"
path="/clickhouse/tables/$CLICKHOUSE_DATABASE/unread"
# With recovery, a replica that joins leaves an entry, and the one of the merge would not be the newest any more.
create unread 1 ", shared_merge_tree_recovery_period_seconds = 0"
create unread 2 ", shared_merge_tree_recovery_period_seconds = 0"
# They would know the entry.
sql "SYSTEM STOP CLEANUP unread_1"
sql "SYSTEM STOP CLEANUP unread_2"
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '2'")
[[ $epoch =~ ^[0-9a-f]{32}$ ]] || exit 1
sql "INSERT INTO unread_1 VALUES (1, 1)"
sql "INSERT INTO unread_1 VALUES (1, 2)"
sql "SYSTEM SYNC REPLICA unread_2"
sql "SYSTEM ENABLE FAILPOINT smt_backup_pause_before_open"
sql "BACKUP TABLE unread_2 TO Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME')" > /dev/null &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_backup_pause_before_open PAUSE"
sql "OPTIMIZE TABLE unread_1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
merge=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
wait_for "SELECT oldest_entry_in_use = toUInt64('${merge#log-}') FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'unread_1' AND epoch = '$epoch'"
round=$(get_round)
create unread 3 ", shared_merge_tree_recovery_period_seconds = 0"
wait_for "SELECT mzxid > $round FROM system.zookeeper WHERE path = '$path' AND name = 'last_cleaning'"
sql "SELECT max(name) = '$merge' FROM system.zookeeper WHERE path = '$path/log'"
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE unread_2"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/epochs/$epoch/active'"
sql "SYSTEM DISABLE FAILPOINT smt_backup_pause_before_open"
wait
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/epochs' AND name = '$epoch'"
wait_for "SELECT count() = 0 FROM system.zookeeper WHERE path = '$path/log' AND name = '$merge'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND name = '$merge'"
sql "ATTACH TABLE unread_2"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'unread_2'"
sql "SELECT p, k FROM unread_2 ORDER BY p, k"
