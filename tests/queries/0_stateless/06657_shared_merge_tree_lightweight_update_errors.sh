#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The session with Keeper ends around the commit of a lightweight `UPDATE`. If it is committed, the error says so, because a client that repeats
# `v = v + 1` would add 2. If Keeper has refused it, it begins again by itself.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 --keeper_max_retries 1000 --keeper_retry_max_backoff_ms 200 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_update_pause_before_commit smt_updater_pause smt_session_pause; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function wait_failpoint()
{
    timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || echo "timeout: $1"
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

# Leaves the update paused before its commit.
function start()
{
    sql "SYSTEM ENABLE FAILPOINT smt_update_pause_before_commit"
    {
        result=$(sql "UPDATE r1 SET v = v + 1 WHERE k = 1")
        [[ -z $result ]] || grep -o "The lightweight UPDATE was committed nevertheless, as the log entry" <<< "$result" || echo "$result"
    } &
    wait_failpoint smt_update_pause_before_commit
}

# While the update waits for the log. There is no new session before `begin_session`.
function end_session()
{
    sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
    sql "SYSTEM RECONNECT ZOOKEEPER"
    wait_failpoint smt_session_pause
    sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
}

function begin_session()
{
    sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
    wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
}

for replica in 1 2; do
    sql "CREATE TABLE r$replica (k UInt64, v UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, enable_block_number_column = 1,
            enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1"
done
sql "INSERT INTO r1 VALUES (1, 1), (2, 2)"

echo "-- after the commit, while the update waits until this server has applied it"
start
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: update%'"
end_session
# Otherwise the update could still see its entry in the next session.
wait
begin_session
sql "SELECT k, v FROM r1 ORDER BY k"

echo "-- Keeper has refused the commit because of an ALTER, and the update looks at what has changed"
start
sql "ALTER TABLE r2 ADD COLUMN n UInt64 SETTINGS alter_sync = 0"
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit"
wait_failpoint smt_updater_pause
end_session
begin_session
wait
sql "SELECT k, v, n FROM r1 ORDER BY k"
