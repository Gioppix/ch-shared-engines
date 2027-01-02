#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Merges that make one row of several, or that remove rows because of their values, beside lightweight updates.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
# Only the merges of this test.
settings="storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, max_bytes_to_merge_at_max_space_in_pool = 1"

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit;
    "
}
trap disable_failpoints EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 -q "$1"
}

# Prints the error of the statement, or nothing.
function try()
{
    sql "$1" 2>&1 | grep -oE -m1 "\([A-Z_]{4,}\)"
}

function wait_failpoint()
{
    timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE" || echo "timeout: $1"
}

function update_during_merge()
{
    sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
    sql "OPTIMIZE TABLE $1 FINAL" &
    wait_failpoint smt_merge_pause_before_commit
    try "$2"
    sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
    wait
    sql "SELECT * FROM $1 ORDER BY ALL"
}

echo "-- CoalescingMergeTree: the joined row has the block number of the first one"
sql "CREATE TABLE coalescing (k UInt64, a Nullable(UInt64), b Nullable(UInt64)) ENGINE = SharedCoalescingMergeTree('$path/coalescing', '1') ORDER BY k SETTINGS $settings"
sql "INSERT INTO coalescing VALUES (1, 1, NULL)"
sql "INSERT INTO coalescing VALUES (1, NULL, 2), (2, 2, 2)"
update_during_merge coalescing "UPDATE coalescing SET b = b + 1 WHERE k = 1"
# These use a mutation instead.
sql "ALTER TABLE coalescing UPDATE b = b + 1 WHERE k = 1 SETTINGS alter_update_mode = 'lightweight', mutations_sync = 2"
sql "DELETE FROM coalescing WHERE k = 2 SETTINGS lightweight_delete_mode = 'lightweight_update', lightweight_deletes_sync = 2"
sql "SELECT * FROM coalescing ORDER BY ALL"
sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'coalescing'"

echo "-- TTL ... GROUP BY"
sql "CREATE TABLE ttl (k UInt64, d DateTime, a UInt64) ENGINE = SharedMergeTree('$path/ttl', '1') ORDER BY k
    TTL d + INTERVAL 1 DAY GROUP BY k SET a = sum(a) SETTINGS $settings"
sql "INSERT INTO ttl VALUES (1, '2020-01-01 00:00:00', 1)"
sql "INSERT INTO ttl VALUES (1, '2020-01-01 00:00:00', 10)"
update_during_merge ttl "UPDATE ttl SET a = a + 1 WHERE k = 1"

echo "-- ReplacingMergeTree: a merge chooses the row by its version"
sql "CREATE TABLE replaced (k UInt64, version UInt64, s String) ENGINE = SharedReplacingMergeTree('$path/replaced', '1', version) ORDER BY k SETTINGS $settings"
sql "INSERT INTO replaced VALUES (1, 1, 'a')"
sql "INSERT INTO replaced VALUES (1, 2, 'b')"
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
sql "OPTIMIZE TABLE replaced FINAL" &
wait_failpoint smt_merge_pause_before_commit
try "UPDATE replaced SET version = 10 WHERE s = 'a'"
sql "SELECT * FROM replaced FINAL"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
wait
sql "SELECT * FROM replaced FINAL"
sql "UPDATE replaced SET s = 'c' WHERE k = 1"
sql "SELECT * FROM replaced FINAL"

echo "-- such a TTL comes while an update is not applied yet, one runs, and one waits for its lock"
sql "CREATE TABLE later (k UInt64, d DateTime, a UInt64) ENGINE = SharedMergeTree('$path/later', '1') ORDER BY k
    SETTINGS $settings, apply_patches_on_merge = 0"
sql "INSERT INTO later VALUES (1, '2020-01-01 00:00:00', 1)"
sql "INSERT INTO later VALUES (1, '2020-01-01 00:00:00', 10)"
sql "UPDATE later SET a = a + 1 WHERE k = 1"
sql "SYSTEM ENABLE FAILPOINT smt_update_pause_before_commit"
try "UPDATE later SET a = a + 100 WHERE k = 1" > "$CLICKHOUSE_TMP/06658_running.txt" &
wait_failpoint smt_update_pause_before_commit
try "UPDATE later SET a = a + 1000 WHERE k = 1" > "$CLICKHOUSE_TMP/06658_waiting.txt" &
sql "ALTER TABLE later MODIFY TTL d + INTERVAL 1 DAY GROUP BY k SET a = sum(a) SETTINGS materialize_ttl_after_modify = 0"
sql "SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit"
wait
cat "$CLICKHOUSE_TMP/06658_running.txt" "$CLICKHOUSE_TMP/06658_waiting.txt"
rm "$CLICKHOUSE_TMP/06658_running.txt" "$CLICKHOUSE_TMP/06658_waiting.txt"
sql "OPTIMIZE TABLE later FINAL"
sql "SELECT sum(a) FROM later"
sql "ALTER TABLE later MODIFY SETTING apply_patches_on_merge = 1"
sql "OPTIMIZE TABLE later FINAL"
sql "OPTIMIZE TABLE later FINAL"
sql "SELECT count(), sum(a) FROM later SETTINGS apply_patch_parts = 0"

echo "-- DEDUPLICATE compares the updated values, whatever the setting says"
sql "CREATE TABLE duplicates (k UInt64, v UInt64, w UInt64, x UInt64) ENGINE = SharedMergeTree('$path/duplicates', '1') ORDER BY k
    SETTINGS $settings, apply_patches_on_merge = 0"
sql "INSERT INTO duplicates VALUES (1, 1, 0, 0), (2, 2, 0, 0)"
sql "UPDATE duplicates SET v = 2 WHERE k = 1"
# Another block, otherwise the table would take it for a repetition of the first insert.
sql "INSERT INTO duplicates VALUES (1, 1, 0, 0), (2, 2, 0, 0), (3, 3, 0, 0)"
sql "OPTIMIZE TABLE duplicates FINAL DEDUPLICATE"
sql "SELECT * FROM duplicates ORDER BY ALL"

echo "-- and waits for an update with a lower block number"
sql "ALTER TABLE duplicates MODIFY SETTING apply_patches_on_merge = 1"
sql "INSERT INTO duplicates VALUES (4, 1, 1, 0), (4, 1, 2, 0)"
sql "SYSTEM ENABLE FAILPOINT smt_update_pause_before_commit"
sql "UPDATE duplicates SET x = 5 WHERE k = 2" &
update=$!
wait_failpoint smt_update_pause_before_commit
sql "UPDATE duplicates SET v = 2 WHERE k = 4 AND w = 2"
try "OPTIMIZE TABLE duplicates PARTITION ID 'all' DEDUPLICATE BY k, v SETTINGS optimize_throw_if_noop = 1"
sql "OPTIMIZE TABLE duplicates FINAL DEDUPLICATE BY k, v SETTINGS optimize_throw_if_noop = 1" &
optimize=$!
sql "SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit"
wait "$update" "$optimize"
sql "SELECT * FROM duplicates ORDER BY ALL"

echo "-- but not for a mutation that comes before an update"
sql "CREATE TABLE mutated (k UInt64, v UInt64, w UInt64) ENGINE = SharedMergeTree('$path/mutated', '1') ORDER BY k
    SETTINGS $settings, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO mutated VALUES (1, 1, 0), (1, 1, 1)"
sql "ALTER TABLE mutated UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0"
sql "UPDATE mutated SET w = 0 WHERE 1"
try "OPTIMIZE TABLE mutated FINAL DEDUPLICATE SETTINGS optimize_throw_if_noop = 1"
sql "SELECT * FROM mutated SETTINGS apply_mutations_on_fly = 1"

echo "-- CLEANUP leaves a row that is not deleted any more"
sql "CREATE TABLE cleaned (k UInt64, version UInt64, is_deleted UInt8) ENGINE = SharedReplacingMergeTree('$path/cleaned', '1', version, is_deleted) ORDER BY k
    SETTINGS $settings, apply_patches_on_merge = 0"
sql "INSERT INTO cleaned VALUES (1, 1, 1), (2, 1, 1)"
sql "UPDATE cleaned SET is_deleted = 0 WHERE k = 1"
sql "ALTER TABLE cleaned MODIFY SETTING allow_experimental_replacing_merge_with_cleanup = 1"
try "UPDATE cleaned SET is_deleted = 0 WHERE k = 2"
sql "INSERT INTO cleaned VALUES (3, 1, 0)"
sql "OPTIMIZE TABLE cleaned FINAL CLEANUP"
sql "SELECT * FROM cleaned ORDER BY ALL"

for table in coalescing ttl replaced later duplicates cleaned; do sql "SYSTEM STOP MERGES $table"; done
