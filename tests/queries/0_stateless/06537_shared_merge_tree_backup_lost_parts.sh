#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint, and SYSTEM DROP REPLICA

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The replica that writes a BACKUP is gone for so long that another one closes its epoch and deletes the objects of parts that are not
# copied yet. The BACKUP must fail. A backup without these rows would be worse than none.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
log="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
# One thread writes the archive, so all parts wait for the first file, which is the definition of the table.
backup="Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME.zip')"

function clean_up()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT backup_pause_before_writing_file"
}
trap clean_up EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
done
sql "INSERT INTO r1 VALUES (1)"
sql "INSERT INTO r1 VALUES (2)"
sql "SYSTEM SYNC REPLICA r2"

sql "SYSTEM ENABLE FAILPOINT backup_pause_before_writing_file"
sql "BACKUP TABLE r1 TO $backup" > "$log" &
sql "SYSTEM WAIT FAILPOINT backup_pause_before_writing_file PAUSE"
sql "DETACH TABLE r1"
# Closes the epoch. Without this statement it would happen after 10 minutes.
sql "SYSTEM DROP REPLICA '1' FROM TABLE r2"
sql "OPTIMIZE TABLE r2 SETTINGS optimize_throw_if_noop = 1"

merge=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
end=$((SECONDS + 120))
while [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND name = '$merge'") != 0 ]] && ((SECONDS < end)); do sleep 0.2; done
echo "entry of the merge: $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND name = '$merge'")"

# It could still have the data.
sql "SYSTEM DROP FILESYSTEM CACHE 's3_cache'"
sql "SYSTEM NOTIFY FAILPOINT backup_pause_before_writing_file"
wait
grep -c "BACKUP_CREATED" "$log"
grep -oE "\((S3_ERROR|FILE_DOESNT_EXIST|UNEXPECTED_END_OF_FILE)\)" "$log" | tail -1
rm "$log"
sql "RESTORE TABLE r1 AS restored FROM $backup SETTINGS structure_only = 1" | grep -oE "\(BACKUP_NOT_FOUND\)" | tail -1

sql "SELECT count(), sum(k) FROM r2"
# The table of the lost name has no rows of its own. The other one stays, so that the audit finds the record of each object.
sql "ATTACH TABLE r1"
sql "DROP TABLE r1 SYNC"
