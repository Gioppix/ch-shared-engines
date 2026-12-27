#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint, and SYSTEM DROP REPLICA

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Which removed parts still have objects, and what they wait for.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
refs="/clickhouse/shared_merge_tree/refs"

function clean_up()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
}
trap clean_up EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

# Each part is one object, whatever settings the test runner chooses.
function create()
{
    sql "CREATE TABLE r$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') PARTITION BY k % 2 ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            old_parts_lifetime = 3600, shared_merge_tree_dropped_parts_lifetime = 86400,
            min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000000, min_bytes_for_wide_part = 1000000000"
}

function garbage()
{
    echo "system.shared_merge_tree_garbage WHERE database = currentDatabase() AND table = 'r1'"
}

# The replicas publish their positions only every 10 seconds.
function wait_for_states()
{
    local end=$((SECONDS + 120)) states
    while ((SECONDS < end)); do
        states=$(sql "SELECT arraySort(groupArray(state::String)) FROM $(garbage)")
        [[ $states == "$1" ]] && return
        sleep 0.2
    done
    echo "timeout: $states instead of $1"
}

function show()
{
    sql "SELECT partition_id, name, source, entry > 0, remove_time > now() - INTERVAL 1 HOUR, own_blobs, own_bytes > 0, state, waits_for, references,
            ready_time - remove_time, exception
        FROM $(garbage) ORDER BY name"
}

create 1
create 2
sql "INSERT INTO r1 VALUES (1)"
sql "INSERT INTO r1 VALUES (3)"
sql "SELECT count() FROM $(garbage)"

echo "-- merged and dropped parts have different times"
sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
sql "INSERT INTO r1 VALUES (2)"
sql "ALTER TABLE r1 DROP PARTITION 0"
wait_for_states "['waits for age','waits for age','waits for age']"
show
sql "SELECT count() FROM (SELECT uid FROM $(garbage) LIMIT 1)"
# Both replicas show the same parts.
sql "SELECT count(), uniqExact(uid) FROM system.shared_merge_tree_garbage WHERE database = currentDatabase() AND partition_id = '1'"

echo "-- another part uses the objects of the dropped one"
uid=$(sql "SELECT uid FROM $(garbage) AND partition_id = '0'")
[[ $uid =~ ^[0-9a-f]{32}-[a-z][0-9]+$ ]] || exit 1
$CLICKHOUSE_KEEPER_CLIENT -q "create '$refs/$uid' ''; create '$refs/$uid/ffffffffffffffffffffffffffffffff-c0' 'x'"
show | head -1
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$refs/$uid'"

echo "-- a replica is gone like after a crash"
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE r2"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
sql "INSERT INTO r1 VALUES (4)"
sql "ALTER TABLE r1 DROP PARTITION 0"
sql "SELECT name, state, has(waits_for, '2'), ready_time FROM $(garbage) ORDER BY entry DESC LIMIT 1"

echo "-- it is back, but its name was removed"
sql "ATTACH TABLE r2"
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "ATTACH TABLE r2"
sql "SELECT name, source, state, exception LIKE '%The name 2 was removed%' FROM system.shared_merge_tree_garbage
    WHERE database = currentDatabase() AND table = 'r2'"
sql "DROP TABLE r2 SYNC"

echo "-- nothing holds the parts any more"
sql "SYSTEM STOP CLEANUP r1"
sql "ALTER TABLE r1 MODIFY SETTING old_parts_lifetime = 0, shared_merge_tree_dropped_parts_lifetime = 0"
wait_for_states "['ready','ready','ready','ready']"
sql "SYSTEM START CLEANUP r1"
wait_for_states "[]"

function show_last_cleaning()
{
    sql "SELECT last_cleaning_time > now() - INTERVAL 1 HOUR, last_cleaning_replica, last_cleaning_error
        FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'r1'"
}
# The result is written at the end of the round.
end=$((SECONDS + 60))
while [[ $(show_last_cleaning) != $'1\t1\t' ]] && ((SECONDS < end)); do sleep 0.2; done
show_last_cleaning
# The table stays, so that the audit finds the record of each object.
