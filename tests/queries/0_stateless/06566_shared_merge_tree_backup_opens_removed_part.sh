#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query waits for a part, and after that needs others, which are merged in the meantime and then opened by a backup. The query must not take
# them, because their objects can be deleted as soon as the backup is done.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function clean_up()
{
    for name in smt_open_part_pause smt_open_part_fail smt_backup_pause_before_open; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap clean_up EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    until [[ $(sql "$1") == "$2" ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.1
    done
}

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

sql "SYSTEM ENABLE FAILPOINT smt_open_part_pause"
sql "INSERT INTO r1 VALUES (0, 1)"
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_open_part_pause PAUSE"
sql "SYSTEM ENABLE FAILPOINT smt_open_part_fail"
sql "INSERT INTO r1 VALUES (1, 2)"
sql "INSERT INTO r1 VALUES (1, 3)"
wait_for "SELECT count() FROM system.virtual_parts WHERE database = currentDatabase() AND table = 'r2' AND open_exception LIKE '%Injected%'" 2

sql "SYSTEM ENABLE FAILPOINT smt_backup_pause_before_open"
sql "BACKUP TABLE r2 PARTITION '1' TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.backup" &
backup=$!
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_backup_pause_before_open PAUSE"

# It waits for the part of the partition 0.
query_id="$CLICKHOUSE_DATABASE-select"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "SELECT _part, groupArray(k) FROM r2 GROUP BY _part ORDER BY _part" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.select" 2>&1 &
select=$!
wait_for "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND elapsed > 1" 1

sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM SYNC REPLICA r2"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
sql "SYSTEM DISABLE FAILPOINT smt_backup_pause_before_open"
wait "$backup"
cut -f2 "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.backup"

echo "still waiting: $(sql "SELECT count() FROM system.processes WHERE query_id = '$query_id'")"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_pause"
wait "$select"
cat "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.select"

sql "CREATE TABLE restored (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k"
sql "RESTORE TABLE r2 AS restored FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS allow_different_table_def = 1" | cut -f2
sql "SELECT * FROM restored ORDER BY k"

rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.backup" "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.select"
