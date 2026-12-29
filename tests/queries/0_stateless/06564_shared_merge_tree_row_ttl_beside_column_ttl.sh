#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A change of the TTL of a column does not keep the rows from expiring by the TTL of the table, also in a part that is too large for other
# merges. The times that belong to the old TTL of the column do not count any more.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1
}

# All rows and all values of `s` have expired, and no merge has seen that yet. Only a merge that drops the whole part has no limit of its size.
function create()
{
    sql "CREATE TABLE $1 (d DateTime, k UInt64, s String TTL d + INTERVAL $2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')
        ORDER BY k TTL d + INTERVAL 1 DAY SETTINGS storage_policy = 's3_cache', max_bytes_to_merge_at_max_space_in_pool = 1"
    sql "SYSTEM STOP TTL MERGES $1"
    sql "INSERT INTO $1 SELECT now() - INTERVAL 10 DAY, number, 'value' FROM numbers(5) SETTINGS optimize_on_insert = 0"
}

echo "-- the rows expire after the change of a column"
create added "50 YEAR"
sql "ALTER TABLE added ADD COLUMN n String TTL d + INTERVAL 50 YEAR"
create modified "50 YEAR"
sql "ALTER TABLE modified MODIFY COLUMN s String TTL d + INTERVAL 60 YEAR SETTINGS materialize_ttl_after_modify = 0"
create removed "50 YEAR"
sql "ALTER TABLE removed MODIFY COLUMN s REMOVE TTL"
create without_column "50 YEAR"
sql "ALTER TABLE without_column DROP COLUMN s"
create renamed "50 YEAR"
sql "ALTER TABLE renamed RENAME COLUMN s TO r"
tables="added modified removed without_column renamed"
for table in $tables; do sql "SYSTEM START TTL MERGES $table"; done
for _ in {1..300}
do
    [ "$(sql "SELECT count() FROM merge(currentDatabase(), '^(${tables// /|})$')")" = 0 ] && break
    sleep 0.2
done
for table in $tables; do echo "$table: $(sql "SELECT count() FROM $table")"; done

echo "-- old times of a column clear nothing, and old times of the rows delete nothing"
create longer_column "1 DAY"
sql "ALTER TABLE longer_column MODIFY COLUMN s String TTL d + INTERVAL 50 YEAR SETTINGS materialize_ttl_after_modify = 0"
sql "ALTER TABLE longer_column MODIFY TTL d + INTERVAL 50 YEAR SETTINGS materialize_ttl_after_modify = 0"
create longer_rows "1 DAY"
sql "ALTER TABLE longer_rows MODIFY TTL d + INTERVAL 50 YEAR SETTINGS materialize_ttl_after_modify = 0"
for table in longer_column longer_rows
do
    sql "SYSTEM START TTL MERGES $table"
    sql "OPTIMIZE TABLE $table FINAL"
    echo "$table: $(sql "SELECT count(), countIf(s = 'value') FROM $table")"
done

echo "-- which hashes the parts have"
function hashes()
{
    sql "SELECT '$1', countIf(match(value, '\nttl hash: ')), countIf(match(value, '\ncolumn ttl hash: ')) FROM system.zookeeper
        WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/$1/parts'"
}
hashes longer_rows
create kept_rows "50 YEAR"
sql "ALTER TABLE kept_rows MODIFY COLUMN s REMOVE TTL"
sql "ALTER TABLE kept_rows UPDATE s = 'other' WHERE 1"
hashes kept_rows

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
