#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint, which works for all tables of the server, and SYSTEM DROP REPLICA

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SYSTEM RESTORE REPLICA is killed after the replica has joined, and before the object storage knows that. The table works, so the server writes
# the join by itself, and does not wait for the period.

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

echo "-- an insert waits for the period, also after a restart"
sql "INSERT INTO t1 VALUES (100)"
sql "DETACH TABLE t2"
sql "ATTACH TABLE t2"
wait_for "SELECT NOT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't2'"
sql "SELECT ($missing) > 0"
