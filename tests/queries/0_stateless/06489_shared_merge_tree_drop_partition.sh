#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send;
        SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_drop_partition_in_small_chunks;
        SYSTEM DISABLE FAILPOINT smt_updater_pause;
    "
}
trap disable_failpoints EXIT

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_deduplicate 1 -q "$1"
}

# If the statement has failed before it gets there, nobody would ever arrive.
function wait_failpoint()
{
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || echo "timeout: $1"
}

# On the other replica, which has to see each statement that was acknowledged.
function show()
{
    sql "SYSTEM SYNC REPLICA r2"
    sql "SELECT p, count(), sum(k) FROM r2 GROUP BY p ORDER BY p"
}

function voids()
{
    sql "SELECT name, arrayStringConcat(extractAll(value, 'void: ([0-9]+\\t[0-9]+)'), ', ') FROM system.zookeeper WHERE path = '$path/block_numbers' ORDER BY name FORMAT TSVRaw"
}

for replica in 1 2; do
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE r$replica (p UInt64, k UInt64) ENGINE = SharedMergeTree('$path', '$replica') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
    sql "SYSTEM STOP MERGES r$replica"
done

echo "-- one partition"
sql "INSERT INTO r1 VALUES (1, 1)"
sql "INSERT INTO r1 VALUES (1, 2)"
sql "INSERT INTO r1 VALUES (2, 10)"
sql "ALTER TABLE r1 DROP PARTITION 1"
show

echo "-- the same rows can be inserted again, but not twice"
sql "INSERT INTO r2 VALUES (1, 1)"
sql "INSERT INTO r1 VALUES (1, 1)"
sql "INSERT INTO r1 VALUES (2, 10)"
show

echo "-- one part"
sql "ALTER TABLE r2 DROP PART '2_0_0_0'"
$CLICKHOUSE_CLIENT -q "ALTER TABLE r1 DROP PART '2_0_0_0'" 2>&1 | grep -o -m1 "NO_SUCH_DATA_PART"
sql "INSERT INTO r1 VALUES (2, 10)"
show
voids

echo "-- not yet"
$CLICKHOUSE_CLIENT -q "ALTER TABLE r1 DETACH PARTITION 1" 2>&1 | grep -o -m1 "NOT_IMPLEMENTED"
$CLICKHOUSE_CLIENT -q "ALTER TABLE r1 DROP PARTITION 1, DROP DETACHED PARTITION 1" 2>&1 | grep -o -m1 "NOT_IMPLEMENTED\|SUPPORT_IS_DISABLED"
show

echo "-- a partition that never existed"
sql "ALTER TABLE r1 DROP PARTITION 3"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/block_numbers' AND name = '3'"

echo "-- an insert that has begun before is not lost. It takes a new block number, which is no error of Keeper"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_send"
sql "INSERT INTO r1 SETTINGS insert_keeper_max_retries = 0, insert_keeper_fault_injection_probability = 0 VALUES (1, 100)" &
wait_failpoint smt_insert_pause_before_send
sql "ALTER TABLE r2 DROP PARTITION 1"
sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_send"
wait
show

echo "-- two drops at the same time"
sql "INSERT INTO r1 VALUES (1, 200)"
sql "SYSTEM ENABLE FAILPOINT smt_drop_partition_pause_before_commit"
sql "ALTER TABLE r1 DROP PARTITION 1" &
wait_failpoint smt_drop_partition_pause_before_commit
sql "ALTER TABLE r2 DROP PARTITION 1"
sql "INSERT INTO r2 VALUES (1, 300)"
sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit"
wait
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/block_numbers/1'"

echo "-- a merge that is committed first"
sql "INSERT INTO r1 VALUES (1, 400)"
sql "INSERT INTO r1 VALUES (1, 500)"
sql "SYSTEM ENABLE FAILPOINT smt_drop_partition_pause_before_commit"
sql "ALTER TABLE r1 DROP PARTITION 1" &
wait_failpoint smt_drop_partition_pause_before_commit
sql "SYSTEM START MERGES r2"
sql "OPTIMIZE TABLE r2 PARTITION 1"
end=$((SECONDS + 60))
while [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/parts' AND name LIKE '1\\_%'") != 1 ]]; do
    ((SECONDS < end)) || { echo "timeout"; break; }
    sleep 0.1
done
sql "SYSTEM STOP MERGES r2"
sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit"
wait
show

echo "-- a very large partition needs several entries"
for i in 1 2 3 4 5; do sql "INSERT INTO r1 VALUES (4, $i)"; done
sql "SYSTEM ENABLE FAILPOINT smt_drop_partition_in_small_chunks"
sql "ALTER TABLE r1 DROP PARTITION 4"
sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_in_small_chunks"
show
sql "SELECT countSubstrings(value, 'remove: ') FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%\nvoid: 4\t%' ORDER BY name"
voids

echo "-- the session changes while the statement reads the log, and it goes on in the next one"
sql "INSERT INTO r1 VALUES (7, 1)"
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "ALTER TABLE r1 DROP PARTITION 7" &
# As soon as it has its block number, it waits for the log.
end=$((SECONDS + 60))
while [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/block_numbers/7'") != 1 ]]; do
    ((SECONDS < end)) || { echo "timeout"; break; }
    sleep 0.1
done
sql "SYSTEM RECONNECT ZOOKEEPER"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
wait
# The other replica has lost its session too, and it can need more time to join again.
end=$((SECONDS + 60))
until sql "SYSTEM SYNC REPLICA r2" 2>/dev/null; do
    ((SECONDS < end)) || { echo "timeout"; break; }
    sleep 0.1
done
show

echo "-- everything"
sql "INSERT INTO r1 VALUES (5, 1), (6, 1)"
sql "TRUNCATE TABLE r2"
show
sql "INSERT INTO r1 VALUES (5, 1), (6, 1)"
show
sql "ALTER TABLE r1 DROP PARTITION ALL"
show
sql "SELECT count() FROM system.zookeeper WHERE path IN ('$path/parts', '$path/attempts')"

echo "-- the tables stay, so that the audit finds the record of each object that was dropped"
sql "INSERT INTO r1 VALUES (1, 600), (5, 1)"
show
