#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The files of a part that was copied from another table can have the metadata version of that table. If a mutation has nothing to do in the part,
# the new one has the same files. But its version has to be the one of the old part in this table. With a higher one, the next RENAME COLUMN
# seemed to be done in the part already. Its mutation could never finish, and queries read defaults. After a CLEAR COLUMN, queries with
# `apply_mutations_on_fly` still read the old values.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
backup="Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME')"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1"
}

function create()
{
    sql "CREATE TABLE $1 (p UInt64, k UInt64, v UInt64, c UInt64) ENGINE = SharedMergeTree('$path/$1', '1') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0"
}

function show()
{
    sql "SELECT p, count(), sum(w) FROM $1 GROUP BY p ORDER BY p"
}

create src
for _ in 1 2 3; do
    sql "ALTER TABLE src ADD COLUMN extra UInt64"
    sql "ALTER TABLE src DROP COLUMN extra"
done
sql "INSERT INTO src SELECT number % 3, number, number, 1 FROM numbers(30)"
sql "BACKUP TABLE src TO $backup FORMAT Null"

create dst
sql "INSERT INTO dst SELECT number % 2 + 2, number, 1000, 1 FROM numbers(10)"
sql "ALTER TABLE dst ATTACH PARTITION 0 FROM src"
sql "ALTER TABLE dst REPLACE PARTITION 2 FROM src"
sql "ALTER TABLE src MOVE PARTITION 1 TO TABLE dst"

create restored
sql "RESTORE TABLE src AS restored FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null"

for table in dst restored; do
    echo "-- $table"
    sql "ALTER TABLE $table UPDATE v = 0 WHERE k = 1000 SETTINGS mutations_sync = 2"
    sql "SYSTEM STOP MERGES $table"
    sql "ALTER TABLE $table CLEAR COLUMN c SETTINGS alter_sync = 0, mutations_sync = 0"
    sql "SELECT 'cleared', countIf(c = 0) = count() FROM $table SETTINGS apply_mutations_on_fly = 1"
    sql "SYSTEM START MERGES $table"
    sql "ALTER TABLE $table UPDATE v = 0 WHERE k = 1000 SETTINGS mutations_sync = 2"
    sql "SYSTEM STOP MERGES $table"
    sql "ALTER TABLE $table RENAME COLUMN v TO w SETTINGS alter_sync = 0, mutations_sync = 0"
    show "$table"
    sql "SYSTEM START MERGES $table"
    sql "ALTER TABLE $table UPDATE w = w + 1 WHERE 1 SETTINGS mutations_sync = 2"
    show "$table"
    sql "SELECT 'not done', count() FROM system.mutations WHERE database = currentDatabase() AND table = '$table' AND NOT is_done"
done

for table in src dst restored; do sql "SYSTEM STOP MERGES $table"; done
