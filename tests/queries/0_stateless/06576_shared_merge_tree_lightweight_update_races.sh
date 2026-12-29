#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Other statements between the read of a lightweight UPDATE and its commit.

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_update_pause_after_block_number;
        SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_move_partition_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
    "
}
trap disable_failpoints EXIT

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 -q "$1"
}

# If the statement has failed before it gets there, nobody would ever arrive.
function wait_failpoint()
{
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || echo "timeout: $1"
}

# Leaves the statement paused before its commit.
function start()
{
    sql "SYSTEM ENABLE FAILPOINT $1"
    { $CLICKHOUSE_CLIENT --enable_lightweight_update 1 -q "$2" 2>&1 | grep -o -m1 "METADATA_MISMATCH\|SUPPORT_IS_DISABLED\|NO_SUCH_COLUMN_IN_TABLE\|UNKNOWN_IDENTIFIER"; } &
    wait_failpoint "$1"
}

function finish()
{
    sql "SYSTEM DISABLE FAILPOINT $1"
    wait
}

function show()
{
    sql "SYSTEM SYNC REPLICA r1"
    sql "SELECT k, v, s FROM r1 WHERE p = $1 ORDER BY k SETTINGS apply_patch_parts = ${2:-1}"
}

function wait_for_mutations()
{
    for _ in {1..300}; do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '${1:-r1}' AND NOT is_done") == 0 ]] && return
        sleep 0.2
    done
    echo "timeout: mutations"
}

for replica in 1 2; do
    sql "CREATE TABLE r$replica (p UInt64, k UInt64, v UInt64, s String) ENGINE = SharedMergeTree('$path', '$replica') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1"
done

echo "-- DROP PARTITION: the update begins again and also changes the row that came after the drop"
sql "INSERT INTO r1 VALUES (0, 1, 1, ''), (1, 1, 1, '')"
start smt_update_pause_before_commit "UPDATE r1 SET v = v + 100 WHERE 1"
sql "ALTER TABLE r2 DROP PARTITION 0"
sql "INSERT INTO r2 VALUES (0, 2, 2, '')"
finish smt_update_pause_before_commit
show 0
show 1

echo "-- ALTER without a mutation"
start smt_update_pause_before_commit "UPDATE r1 SET v = v + 100 WHERE 1"
sql "ALTER TABLE r2 ADD COLUMN n UInt64 SETTINGS alter_sync = 0"
finish smt_update_pause_before_commit
show 0
show 1

echo "-- ALTER with a mutation"
start smt_update_pause_before_commit "UPDATE r1 SET n = 5 WHERE 1"
sql "ALTER TABLE r2 RENAME COLUMN n TO m SETTINGS alter_sync = 0"
finish smt_update_pause_before_commit
sql "SYSTEM SYNC REPLICA r1"
sql "SELECT sum(m) FROM r1"
sql "UPDATE r1 SET m = 5 WHERE 1"
sql "SELECT sum(m) FROM r1"
wait_for_mutations

echo "-- ALTER that took its block number before the update, but is committed after that"
start smt_mutation_pause_before_commit "ALTER TABLE r2 RENAME COLUMN m TO n SETTINGS alter_sync = 0"
alter=$!
start smt_update_pause_after_block_number "UPDATE r1 SET m = 6 WHERE 1 SETTINGS update_sequential_consistency = 0"
sql "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"
wait "$alter"
finish smt_update_pause_after_block_number
sql "SELECT sum(n) FROM r1"
wait_for_mutations

echo "-- a TTL that is younger than the update, with bounds from a mutation that is older than the update"
sql "CREATE TABLE ttl (k UInt64, d DateTime) ENGINE = SharedMergeTree('${path}_ttl', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1"
sql "INSERT INTO ttl SELECT number, '2020-01-01 00:00:00' FROM numbers(100)"
sql "SYSTEM STOP MERGES ttl"
sql "ALTER TABLE ttl UPDATE d = '2020-01-02 00:00:00' WHERE 1 SETTINGS mutations_sync = 0"
sql "UPDATE ttl SET d = '2100-01-01 00:00:00' WHERE k % 2"
sql "ALTER TABLE ttl MODIFY TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0"
sql "SYSTEM START MERGES ttl"
wait_for_mutations ttl
sql "SELECT count(), max(delete_ttl_info_max) BETWEEN '2020-01-01' AND '2021-01-01' FROM system.parts WHERE database = currentDatabase() AND table = 'ttl' AND active AND partition_id = 'all'"
sql "OPTIMIZE TABLE ttl FINAL"
sql "OPTIMIZE TABLE ttl FINAL"
sql "SELECT count(), countIf(d > '2099-01-01') FROM ttl"

echo "-- a merge does not apply the update, and the column of the TTL has another name since then"
sql "CREATE TABLE renamed (k UInt64, d DateTime, x UInt64) ENGINE = SharedMergeTree('${path}_renamed', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, merge_with_ttl_timeout = 0, apply_patches_on_merge = 0"
sql "SYSTEM STOP MERGES renamed"
sql "INSERT INTO renamed SELECT number, '2020-01-01 00:00:00', 0 FROM numbers(10)"
sql "INSERT INTO renamed SELECT number, '2020-01-01 00:00:00', 0 FROM numbers(10)"
sql "UPDATE renamed SET d = '2100-01-01 00:00:00' WHERE k % 2"
# It cannot be done, so the next one waits, too.
sql "ALTER TABLE renamed UPDATE x = throwIf(k = 1) WHERE 1 SETTINGS mutations_sync = 0"
sql "ALTER TABLE renamed RENAME COLUMN d TO e SETTINGS alter_sync = 0, mutations_sync = 0"
sql "ALTER TABLE renamed MODIFY TTL e + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0, alter_sync = 0"
sql "SYSTEM START MERGES renamed"
for _ in {1..300}; do
    [[ $(sql "SELECT count() < 2 FROM system.parts WHERE database = currentDatabase() AND table = 'renamed' AND active AND partition_id = 'all'") == 1 ]] && break
    sql "OPTIMIZE TABLE renamed FINAL" > /dev/null 2>&1
    sleep 0.2
done
sql "SELECT countIf(NOT is_done) FROM system.mutations WHERE database = currentDatabase() AND table = 'renamed'"
sql "SELECT count(), countIf(e > '2099-01-01') FROM renamed"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'renamed' AND command LIKE '%throwIf%' FORMAT Null"
wait_for_mutations renamed
sql "OPTIMIZE TABLE renamed FINAL"
sql "SELECT count(), countIf(e > '2099-01-01') FROM renamed"

echo "-- a merge and a mutation: the update comes before the mutation"
sql "INSERT INTO r1 (p, k, v, s) VALUES (3, 1, 1, '')"
sql "INSERT INTO r1 (p, k, v, s) VALUES (3, 2, 2, '')"
start smt_update_pause_before_commit "UPDATE r1 SET v = v + 1 WHERE p = 3"
sql "OPTIMIZE TABLE r2 PARTITION 3 FINAL"
sql "ALTER TABLE r2 UPDATE v = v * 10 WHERE p = 3 SETTINGS mutations_sync = 0"
finish smt_update_pause_before_commit
wait_for_mutations
show 3 0

echo "-- a merge does not go past the update for a newer one"
sql "INSERT INTO r1 (p, k, v, s) VALUES (4, 1, 1, '')"
sql "INSERT INTO r1 (p, k, v, s) VALUES (4, 2, 2, '')"
start smt_update_pause_before_commit "UPDATE r1 SET v = 1000 WHERE p = 4"
sql "UPDATE r2 SET s = 'new' WHERE p = 4"
# It reads the column that the other one writes, so it has to wait for its end.
sql "UPDATE r2 SET v = v + 1 WHERE p = 4 SETTINGS lock_acquire_timeout = 1" 2>&1 | grep -o -m1 TIMEOUT_EXCEEDED || echo "did not wait"
sql "OPTIMIZE TABLE r2 PARTITION 4 FINAL"
finish smt_update_pause_before_commit
show 4
sql "OPTIMIZE TABLE r2 PARTITION 4 FINAL"
show 4 0

echo "-- DETACH PARTITION finds an update that was committed after its look"
start smt_drop_partition_pause_before_commit "ALTER TABLE r2 DETACH PARTITION 4"
sql "UPDATE r1 SET s = 'newer' WHERE p = 4"
finish smt_drop_partition_pause_before_commit
show 4

echo "-- and so does MOVE PARTITION"
sql "CREATE TABLE moved AS r1 ENGINE = SharedMergeTree('${path}_moved', '1') PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1"
sql "OPTIMIZE TABLE r2 PARTITION 4 FINAL"
start smt_move_partition_pause_before_commit "ALTER TABLE r2 MOVE PARTITION 4 TO TABLE moved"
sql "UPDATE r1 SET s = 'newest' WHERE p = 4"
finish smt_move_partition_pause_before_commit
sql "SELECT count() FROM moved"
show 4

echo "-- the reply of Keeper is lost"
for failpoint in smt_commit_write_zk_fail_before_op smt_commit_write_zk_fail_after_op; do
    sql "SYSTEM ENABLE FAILPOINT $failpoint"
    sql "UPDATE r1 SET v = v + 1 WHERE p = 4"
    sql "SYSTEM DISABLE FAILPOINT $failpoint"
    show 4
done
