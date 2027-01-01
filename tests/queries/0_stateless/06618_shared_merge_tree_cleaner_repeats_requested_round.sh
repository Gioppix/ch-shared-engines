#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: enables a failpoint, which works for all tables of the server, and ends its session with Keeper
# long: a server writes a mark every 30 seconds

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A round of cleaning that somebody has asked for can be impossible at that moment. It is tried again soon, and not only after the period.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
root=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_requested_round; SYSTEM DISABLE FAILPOINT smt_session_pause_before_joined;
    SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_entry; SYSTEM DISABLE FAILPOINT smt_cleaner_one_record_in_batch"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# With recovery, because only servers with such a table write marks.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1, old_parts_lifetime = 0,
        cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "SYSTEM STOP CLEANUP t"
for k in 1 2; do sql "INSERT INTO t VALUES ($k)"; done
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"
# The cleaner never removes the newest entry of the log.
sql "INSERT INTO t VALUES (3)"
garbage="system.shared_merge_tree_garbage WHERE database = currentDatabase() AND table = 't'"
wait_for "SELECT countIf(state = 'ready') = 2 FROM $garbage"
wait_for "SELECT count() > 0 FROM system.zookeeper WHERE path = '$root/marks'"

echo "-- a new session waits for the next mark, and an entry of the log arrives before the round ends"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT count() FROM system.zookeeper WHERE name = 'active' AND path IN (
        SELECT concat('$path/epochs/', name) FROM system.zookeeper WHERE path = '$path/epochs')
    AND ephemeralOwner = (SELECT client_id FROM system.zookeeper_connection WHERE name = 'default')"
wait_for "SYSTEM SYNC REPLICA t; SELECT 1"
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_pause_after_requested_round"
sql "SYSTEM START CLEANUP t"
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_cleaner_pause_after_requested_round PAUSE" || echo "timeout"
sql "INSERT INTO t VALUES (4)"
sql "SYSTEM SYNC REPLICA t"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_requested_round"

wait_for "SELECT count() = 0 FROM $garbage"
sql "SELECT count(), sum(k) FROM t"

echo "-- the table has no session"
sql "SYSTEM STOP CLEANUP t"
sql "INSERT INTO t VALUES (5)"
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"
sql "INSERT INTO t VALUES (6)"
wait_for "SELECT count() > 0 AND countIf(state != 'ready') = 0 FROM $garbage"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause_before_joined"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'"
sql "SYSTEM START CLEANUP t"
# Until the cleaner has seen that there is no session.
wait_for "SELECT count() = 1 FROM system.background_schedule_pool WHERE database = currentDatabase() AND table = 't'
    AND log_name LIKE '%SharedMergeTreeCleaner)' AND delayed AND NOT scheduled AND NOT executing"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause_before_joined"
wait_for "SELECT count() = 0 FROM $garbage"
sql "SELECT count(), sum(k) FROM t"

echo "-- the session ends during the round"
sql "SYSTEM STOP CLEANUP t"
for k in 7 8; do
    sql "INSERT INTO t VALUES ($k)"
    sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"
done
sql "INSERT INTO t VALUES (9)"
wait_for "SELECT count() > 0 AND countIf(state != 'ready') = 0 FROM $garbage"
# Otherwise all entries go together.
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_one_record_in_batch"
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_pause_after_entry"
sql "SYSTEM START CLEANUP t"
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_cleaner_pause_after_entry PAUSE" || echo "timeout"
sql "SELECT count() > 0 FROM $garbage"
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_pause_after_entry"
wait_for "SELECT count() = 0 FROM $garbage"
sql "SELECT count(), sum(k) FROM t"
