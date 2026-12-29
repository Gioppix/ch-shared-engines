#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" < /dev/null
}

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
backup="Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME')"
for r in 1 2; do
    sql "CREATE TABLE r$r (k UInt64) ENGINE = SharedMergeTree('$path', '$r') ORDER BY k SETTINGS storage_policy = 's3_cache'"
done
sql "INSERT INTO r1 VALUES (10)"
sql "BACKUP TABLE r1 TO $backup FORMAT Null"
sql "DROP TABLE r1 SYNC"
sql "TRUNCATE TABLE r2"

# The definition in the backup points back to the live table. It is empty when the new replica joins,
# but the other replica inserts the row before the commit. Only a pre-existing table may opt in to appending.
log="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
trap 'sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit"' EXIT
sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit"
sql "RESTORE TABLE r1 FROM $backup SETTINGS allow_non_empty_tables = 1" > "$log" 2>&1 &
restore_pid=$!
timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE"
sql "INSERT INTO r2 VALUES (10)"
sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit"
if wait "$restore_pid"; then
    echo "Unexpected success"
else
    grep -o -m1 '(CANNOT_RESTORE_TABLE)' "$log" || cat "$log"
fi
for r in 1 2; do
    sql "SELECT count(), sum(k) FROM r$r"
done
