#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint, which works for all tables of the server, SYSTEM DROP REPLICA, and SYSTEM RECONNECT ZOOKEEPER

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SYSTEM RESTORE REPLICA is killed after the replica has joined, and before the object storage knows that. The table works, so the server writes
# the join by itself, and does not wait for the period.
# A `CREATE TABLE` in the same situation ends if somebody recovers the table in another Keeper meanwhile.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 "${@:2}" -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"' EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# How many entries of the log the object storage lacks.
missing="SELECT (SELECT toInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/log')
    - (SELECT toInt64(extract(value, 'position: ([0-9]*)')) FROM system.zookeeper WHERE path = '$path' AND name = 'recovery')"

for i in 1 2; do
    # With such a long period, only statements write to the object storage.
    sql "CREATE TABLE t$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000"
done

for next in same_session after_restart; do
    echo "-- $next"
    sql "DETACH TABLE t2"
    sql "SYSTEM DROP REPLICA '2' FROM TABLE t1"
    sql "ATTACH TABLE t2"
    sql "INSERT INTO t1 SELECT count() FROM t1"
    sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
    sql "SYSTEM RESTORE REPLICA t2" --query_id "$CLICKHOUSE_DATABASE-$next" > /dev/null &
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/members' AND name = '2'"
    wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't2'"
    sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-$next' SYNC FORMAT Null"
    wait
    sql "SELECT ($missing) > 0"
    [[ $next == after_restart ]] && sql "DETACH TABLE t2"
    sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
    [[ $next == after_restart ]] && sql "ATTACH TABLE t2"
    wait_for "SELECT ($missing) = 0"
    sql "SYSTEM SYNC REPLICA t2"
    sql "SELECT count() FROM t2"
done

echo "-- an insert waits for the period, also in a new session"
sql "INSERT INTO t1 VALUES (100)"
sessions="FROM system.zookeeper WHERE path IN (SELECT concat('$path/epochs/', name) FROM system.zookeeper WHERE path = '$path/epochs') AND name = 'active'"
session=$(sql "SELECT max(ephemeralOwner) $sessions")
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT countIf(ephemeralOwner != $session) = 2 $sessions"
wait_for "SELECT countIf(NOT is_readonly) = 2 FROM system.replicas WHERE database = currentDatabase()"
# The first run of the new session comes up to 5 seconds later. On a slow machine this sees less, but it cannot fail.
sleep 6
sql "SELECT ($missing) > 0"

echo "-- after a restart, the replica joins again, and the insert is written together with the join"
sql "DETACH TABLE t2"
sql "ATTACH TABLE t2"
wait_for "SELECT ($missing) = 0"

echo "-- the table is recovered in another Keeper, while a new replica waits"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_client_repeats_write"
output="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.txt"
sql "CREATE TABLE t3 (k UInt64) ENGINE = SharedMergeTree('$path', '3') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000" --max_execution_time 60 > "$output" &
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/members' AND name = '3'"
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
root=$(sql "SELECT value FROM system.server_settings WHERE name = 'shared_merge_tree_root_path'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '$root/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")
sql "INSERT INTO FUNCTION s3('${url}recovery/$incarnation/generation-0000000001', 'clickhouse', 'clickhouse', 'RawBLOB', 'x String')
    SELECT 'format version: 1\ndecision: closed\n'"
sql "SYSTEM DISABLE FAILPOINT smt_recovery_client_repeats_write"
wait
grep -oE "but the object storage does not have it yet|The table was recovered in another Keeper|\([A-Z_]{4,}\)" "$output" | awk '!seen[$0]++'
rm "$output"
sql "EXISTS TABLE t3"
