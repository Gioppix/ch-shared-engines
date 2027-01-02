#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, which work for all tables of the server, and SYSTEM RECONNECT ZOOKEEPER

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica has a watch on the next entry of the log. Usually the request that reads an entry also sets the watch on the one after it. If a replica
# thought that it had a watch and did not, it would stay behind without an error, until something else wakes it up. So nothing else happens here.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
failpoint=smt_updater_pause

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT $failpoint; SYSTEM DISABLE FAILPOINT smt_apply_log_pause_before_entry"' EXIT

rows=0
function insert()
{
    sql "INSERT INTO t_1 VALUES ($((rows++)))"
}

function insert_in_background()
{
    sql "INSERT INTO t_1 VALUES ($rows)" &
    ((++rows))
}

function wait_for()
{
    local end=$((SECONDS + 60))
    until [[ $(sql "$1") == 1 ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; return 1; }
        sleep 0.1
    done
}

# They are committed, also if no replica has read them.
function wait_for_entries()
{
    wait_for "SELECT count() = $rows FROM system.zookeeper WHERE path = '$path/parts'"
}

# The query does not ask Keeper, so it does not help the replica.
function wait_for_rows()
{
    local end=$((SECONDS + 60))
    until [[ $(sql "SELECT count() FROM t_2") == "$rows" ]]; do
        ((SECONDS < end)) || { echo "$1: t_2 does not see $rows rows"; return 1; }
        sleep 0.1
    done
}

for replica in 1 2; do
    sql "CREATE TABLE t_$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_recovery_period_seconds = 0"
done

echo "-- one entry after the other"
for _ in {1..20}; do
    insert
    wait_for_rows "single" || break
done
sql "SYSTEM FLUSH LOGS zookeeper_log"
# Without the watch in the other request, there is one of these for each entry and replica, so 40. An item of a multi request has another `request_idx`.
sql "SELECT if(count() < 20, 'few requests for a watch alone', 'requests for a watch alone: ' || count()) FROM system.zookeeper_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND type = 'Request' AND op_num = 'Exists' AND request_idx = 0
        AND startsWith(path, '$path/log/')"

echo "-- the first entry after the table was attached again"
for _ in 1 2 3; do
    sql "DETACH TABLE t_2"
    sql "ATTACH TABLE t_2"
    sql "SYSTEM SYNC REPLICA t_2"
    insert
    wait_for_rows "attached" || break
done

echo "-- several entries in one request, and then a single one"
for entries in 2 3 4 5 9; do
    sql "SYSTEM ENABLE FAILPOINT $failpoint"
    for _ in $(seq "$entries"); do
        insert_in_background
    done
    wait_for_entries
    sql "SYSTEM DISABLE FAILPOINT $failpoint"
    wait
    wait_for_rows "$entries at once" || break
    for _ in 1 2; do
        insert
        wait_for_rows "after $entries at once" || break 2
    done
done

echo "-- an entry arrives while the one before it is applied"
for _ in {1..5}; do
    sql "SYSTEM ENABLE FAILPOINT smt_apply_log_pause_before_entry"
    insert_in_background
    sql "SYSTEM WAIT FAILPOINT smt_apply_log_pause_before_entry PAUSE"
    wait_for "SELECT count() > 0 FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 't_2'
        AND log_name LIKE '%SharedMergeTreePartsUpdater)' AND executing"
    insert_in_background
    wait_for_entries
    sql "SYSTEM DISABLE FAILPOINT smt_apply_log_pause_before_entry"
    wait
    wait_for_rows "while applying" || break
done

echo "-- a new session"
for _ in 1 2 3; do
    # This request finds nothing, and its session ends with the watches that it has set.
    sql "SYSTEM SYNC REPLICA t_2"
    sql "SYSTEM RECONNECT ZOOKEEPER"
    # A replica looks writable until it has noticed that its session is gone.
    wait_for "SELECT count() = 2 FROM system.zookeeper WHERE name = 'active' AND path IN (
            SELECT concat('$path/epochs/', name) FROM system.zookeeper WHERE path = '$path/epochs')
        AND ephemeralOwner = (SELECT client_id FROM system.zookeeper_connection WHERE name = 'default')"
    wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
    for _ in 1 2 3; do
        insert
        wait_for_rows "new session" || break 2
    done
done

echo "-- many questions for the newest state"
for _ in {1..20}; do
    sql "SYSTEM SYNC REPLICA t_2"
done
insert
wait_for_rows "after the questions"
# Of each replica on the next entry and on the one after it. A watch on an entry that is there already stays until that entry is removed.
sql "SELECT if(count() <= 4, 'few watches', 'watches: ' || count()) FROM system.zookeeper_watches
    WHERE path LIKE '$path/log/log-%' AND toUInt64(substring(path, -10)) > (SELECT max(toUInt64(substring(name, -10))) FROM system.zookeeper WHERE path = '$path/log')"

sql "SELECT count() = $rows, sum(k) = $((rows * (rows - 1) / 2)) FROM t_2"
