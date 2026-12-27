#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# BACKUP of a table with two replicas. The backups are restored into `MergeTree` tables, because they have nothing of our formats.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function clean_up()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_backup_pause_before_open"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT backup_pause_before_writing_file"
}
trap clean_up EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}
# Large files are copied inside the object storage, and small ones, which are not objects, go through the server.
s3_backup="S3(s3_conn, 'backups/$CLICKHOUSE_DATABASE/${CLICKHOUSE_TEST_UNIQUE_NAME}_both')"

# The id is different each time.
function status()
{
    cut -f 2
}

function rows()
{
    sql "SELECT '$1', count(), arraySort(groupArray(k)) FROM $1"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64, PROJECTION p (SELECT sum(k))) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY k % 2 ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
            old_parts_lifetime = 0, shared_merge_tree_dropped_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
done
for i in 1 2 3 4 5 6 7; do
    sql "CREATE TABLE m$i (k UInt64, PROJECTION p (SELECT sum(k))) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k"
done

echo "-- two replicas in one backup: each path has all rows once"
sql "INSERT INTO r1 VALUES (2), (4)"
sql "INSERT INTO r1 VALUES (6)"
sql "INSERT INTO r2 VALUES (1)"
sql "BACKUP TABLE r1, TABLE r2 TO $s3_backup" | status
sql "RESTORE TABLE r1 AS m1, TABLE r2 AS m2 FROM $s3_backup SETTINGS allow_different_table_def = 1" | status
rows m1
rows m2
sql "SELECT sum(k) FROM m1 SETTINGS force_optimize_projection = 1"

echo "-- the writer has only its own partitions, so they have to be the same for both"
function back_up_both()
{
    echo "$1: $(sql "BACKUP $1 TO $(backup "$2")" | grep -oE "BACKUP_CREATED|with different partitions|\(CANNOT_BACKUP_TABLE\)" | uniq | paste -sd ' ')"
}
back_up_both "TABLE r1, TABLE r2 PARTITION '1'" both1
back_up_both "TABLE r1 PARTITION '1', TABLE r2" both2
back_up_both "TABLE r1 PARTITION '0', TABLE r2 PARTITION '1'" both3
back_up_both "TABLE r1 PARTITIONS '0', '1', TABLE r2 PARTITIONS '1', '0'" both4
sql "RESTORE TABLE r1 AS m6, TABLE r2 AS m7 FROM $(backup both4) SETTINGS allow_different_table_def = 1" | status
rows m6
rows m7

echo "-- one partition"
sql "BACKUP TABLE r2 PARTITION '1' TO $(backup partition)" | status
sql "RESTORE TABLE r2 AS m3 FROM $(backup partition) SETTINGS allow_different_table_def = 1" | status
rows m3

echo "-- all parts of the backup are merged or dropped before it reads them"
sql "SYSTEM ENABLE FAILPOINT smt_backup_pause_before_open"
sql "BACKUP TABLE r1 TO $(backup slow)" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log" &
sql "SYSTEM WAIT FAILPOINT smt_backup_pause_before_open PAUSE"

function last_entry()
{
    sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'"
}
sql "OPTIMIZE TABLE r1 PARTITION 0 SETTINGS optimize_throw_if_noop = 1"
merge=$(last_entry)
sql "ALTER TABLE r1 DROP PARTITION 1"
drop=$(last_entry)
# These rows are too late for the backup, and nothing holds their part. So its objects are deleted, and the entry goes.
sql "INSERT INTO r1 VALUES (3)"
sql "ALTER TABLE r1 DROP PARTITION 1"
other_drop=$(last_entry)
sql "INSERT INTO r1 VALUES (8)"

function has_entry()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND name = '$1'"
}
end=$((SECONDS + 120))
while [[ $(has_entry "$other_drop") != 0 ]] && ((SECONDS < end)); do sleep 0.2; done
echo "merge: $(has_entry "$merge"), drop: $(has_entry "$drop"), other drop: $(has_entry "$other_drop")"

sql "SYSTEM NOTIFY FAILPOINT smt_backup_pause_before_open"
wait
status < "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
sql "RESTORE TABLE r1 AS m4 FROM $(backup slow) SETTINGS allow_different_table_def = 1" | status
rows m4
rows r1

echo "-- after the backup nothing holds them any more"
end=$((SECONDS + 120))
while [[ $(has_entry "$merge")$(has_entry "$drop") != 00 ]] && ((SECONDS < end)); do sleep 0.2; done
echo "merge: $(has_entry "$merge"), drop: $(has_entry "$drop")"

echo "-- the table is detached while its parts are copied"
function epochs()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/epochs'"
}
# One thread writes the archive, so all parts wait for the first file, which is the definition of the table.
sql "SYSTEM ENABLE FAILPOINT backup_pause_before_writing_file"
sql "BACKUP TABLE r1 TO $(backup detached.zip)" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log" &
sql "SYSTEM WAIT FAILPOINT backup_pause_before_writing_file PAUSE"
echo "epochs: $(epochs)"
sql "DETACH TABLE r1"
# Without it the other replica could delete the objects.
echo "epochs: $(epochs)"
sql "SYSTEM NOTIFY FAILPOINT backup_pause_before_writing_file"
wait
status < "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
sql "ATTACH TABLE r1"
sql "RESTORE TABLE r1 AS m5 FROM $(backup detached.zip) SETTINGS allow_different_table_def = 1" | status
rows m5

echo "-- the definition does not lead back to the living table"
sql "CREATE TABLE d UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO d VALUES (1)"
sql "BACKUP TABLE d TO $(backup definition)" | status
sql "RESTORE TABLE d AS d2 FROM $(backup definition) SETTINGS structure_only = 1" | status
rows d2
sql "SELECT uniqExact(zookeeper_path), sum(total_replicas) FROM system.replicas WHERE database = currentDatabase() AND table IN ('d', 'd2')"
# Tables with rows stay, so that the audit finds the record of each object.
