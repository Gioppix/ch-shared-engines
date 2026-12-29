#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Merges of the patch parts of lightweight updates, and their removal after all parts have applied them.

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_forget_done_mutations_early;
    "
}
trap disable_failpoints EXIT

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
# Only the merges of this test.
settings="storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1,
    cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"

function sql()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 -q "$1"
}

function count_patches()
{
    sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active AND partition_id LIKE 'patch-%-$2'"
}

function wait_for()
{
    for _ in {1..300}; do
        [[ $($2) == "$3" ]] && return
        sleep 0.2
    done
    echo "timeout: $1"
}

function count_mutations() { sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'quiet'"; }
function count_patches_of_0() { count_patches r1 0; }
function count_patches_of_1() { count_patches r1 1; }
function count_patches_of_quiet() { count_patches quiet all; }

function merge_patches()
{
    sql "SYSTEM SYNC REPLICA r1"
    for partition in $(sql "SELECT DISTINCT partition_id FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition_id LIKE 'patch-%-$1'"); do
        sql "OPTIMIZE TABLE r1 PARTITION ID '$partition' FINAL"
    done
    count_patches r1 "$1"
}

function show()
{
    sql "SELECT p, count(), sum(v), groupArraySorted(3)(v) FROM r1 WHERE p = $1 GROUP BY p SETTINGS apply_patch_parts = ${2:-1}"
}

for replica in 1 2; do
    sql "CREATE TABLE r$replica (p UInt64, k UInt64, v UInt64) ENGINE = SharedMergeTree('$path/t', '$replica') PARTITION BY p ORDER BY k SETTINGS $settings"
done

echo "-- the newest value of each row stays"
sql "INSERT INTO r1 SELECT number % 2, number, number FROM numbers(20)"
sql "UPDATE r1 SET v = 100 WHERE p = 0 AND k < 10"
sql "UPDATE r1 SET v = v + 1 WHERE p = 0 AND k < 4"
sql "UPDATE r1 SET v = 200 WHERE p = 0 AND k = 18"
show 0
count_patches r1 0
merge_patches 0
show 0

echo "-- not over a part that needs only some of them"
sql "INSERT INTO r1 VALUES (0, 100, 1)"
sql "UPDATE r1 SET v = v + 1 WHERE p = 0"
merge_patches 0
show 0

echo "-- all parts have applied them"
sql "OPTIMIZE TABLE r2 PARTITION 0 FINAL"
wait_for "removal" count_patches_of_0 0
show 0 0

echo "-- a merge that is not committed yet still needs its patch, also if its job does not count"
sql "UPDATE r1 SET v = v + 1000 WHERE 1"
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
sql "OPTIMIZE TABLE r1 PARTITION 0 FINAL" &
merge=$!
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE" || echo "timeout: merge"
# Nobody needs the one of the other partition any more, so when it is gone, a round has looked at both.
sql "SYSTEM SYNC REPLICA r2"
part=$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active AND partition_id = '1'")
sql "ALTER TABLE r2 DROP PART '$part'"
wait_for "removal in the other partition" count_patches_of_1 0
count_patches r1 0
show 0
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
wait "$merge"
wait_for "removal after the merge" count_patches_of_0 0
show 0 0

echo "-- the patch has an older structure than the table"
sql "CREATE TABLE quiet (k UInt64, v UInt64) ENGINE = SharedMergeTree('$path/quiet', '1') ORDER BY k SETTINGS $settings, finished_mutations_to_keep = 0"
sql "INSERT INTO quiet SELECT number, number FROM numbers(10)"
sql "SYSTEM STOP MERGES quiet"
sql "UPDATE quiet SET v = 100 WHERE k < 5"
sql "ALTER TABLE quiet RENAME COLUMN v TO w SETTINGS alter_sync = 0, mutations_sync = 0"
sql "SELECT sum(w) FROM quiet"
sql "SYSTEM ENABLE FAILPOINT smt_forget_done_mutations_early"
sql "SYSTEM START MERGES quiet"
wait_for "removal of the old patch" count_patches_of_quiet 0
wait_for "end of the mutation" count_mutations 0
sql "SELECT sum(w) FROM quiet SETTINGS apply_patch_parts = 0"

echo "-- many small updates stop the inserts only until their patch parts are merged"
sql "CREATE TABLE many (k UInt64, v UInt64) ENGINE = SharedMergeTree('$path/many', '1') ORDER BY k SETTINGS storage_policy = 's3_cache',
    enable_block_number_column = 1, enable_block_offset_column = 1, parts_to_throw_insert = 10"
sql "SYSTEM STOP MERGES many"
sql "INSERT INTO many SELECT number, 0 FROM numbers(20)"
for i in {1..12}; do sql "UPDATE many SET v = $i WHERE k = $i"; done
function insert() { sql "INSERT INTO many VALUES (100, 100)" 2>&1 | grep -o -m1 TOO_MANY_PARTS || echo inserted; }
insert
sql "SYSTEM START MERGES many"
wait_for "an insert" insert inserted
sql "SELECT count(), sum(v) FROM many"

for table in r1 r2 quiet many; do sql "SYSTEM STOP MERGES $table"; done
