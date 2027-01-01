#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A new session of a table with recovery compares the log in Keeper with the object storage. Under load, others write the next part of the log before this
# is ready, each time. That must not keep the table readonly.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
failpoint=smt_recovery_pause_in_comparison

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT $failpoint"' EXIT

function create()
{
    sql "CREATE TABLE t_$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') PARTITION BY k ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1"
}

# The object storage has the log up to these statements when they return. So the position in Keeper moves while the other replica compares.
function move_position()
{
    sql "SYSTEM WAIT FAILPOINT $failpoint PAUSE"
    sql "ALTER TABLE t_1 DROP PARTITION $1"
    sql "ALTER TABLE t_1 DROP PARTITION $(($1 + 1))"
    sql "SYSTEM NOTIFY FAILPOINT $failpoint"
}

create 1
create 2
sql "INSERT INTO t_1 SELECT number FROM numbers(10)"
sql "SYSTEM SYNC REPLICA t_2"
sql "DETACH TABLE t_2"

# The failpoint stays on, so whoever compares a second time stops there.
echo "-- a replica that comes back"
sql "SYSTEM ENABLE FAILPOINT $failpoint"
# It returns after the first comparison.
sql "ATTACH TABLE t_2" &
move_position 0
end=$((SECONDS + 60))
until [[ $(sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't_2'") == 0 ]]; do
    ((SECONDS < end)) || { echo "timeout"; break; }
    sleep 0.1
done

echo "-- a new replica"
create 3 &
move_position 2
for _ in {1..600}; do
    kill -0 $! 2>/dev/null || break
    sleep 0.1
done
kill -0 $! 2>/dev/null && echo "timeout"
sql "SYSTEM DISABLE FAILPOINT $failpoint"
wait

for replica in 2 3; do
    sql "INSERT INTO t_$replica VALUES ($replica * 100)"
done
for replica in 1 2 3; do
    sql "SYSTEM SYNC REPLICA t_$replica"
    sql "SELECT groupArray(k) FROM (SELECT k FROM t_$replica ORDER BY k)"
done
sql "SELECT total_replicas, active_replicas FROM system.replicas WHERE database = currentDatabase() AND table = 't_1'"
