#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Two clients insert the same data, the second one after the table has forgotten the token of the first one. Both inserts are confirmed. Then
# Keeper is lost, and the object storage knows only the first one. The recovered table knows its token, but this does not show that it has the
# rows of the second one. So the error of ATTACH PART must not say that.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000,
    shared_merge_tree_disable_merges_and_mutations_assignment = 1, index_granularity = 8192, index_granularity_bytes = 10485760"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function insert()
{
    sql "INSERT INTO $1 SETTINGS insert_deduplication_token = '$2' VALUES ($3)"
}

function show_rows()
{
    sql "SELECT p, groupArray(k) FROM $1 GROUP BY p ORDER BY p"
}

sql "CREATE TABLE lost (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k
    SETTINGS $settings, replicated_deduplication_window_seconds = 0"
insert lost same "1, 100"
insert lost other "9, 900"
# It returns when the object storage has everything before it.
sql "ALTER TABLE lost DROP PARTITION 9"

echo "-- the table forgets the first token, because the other one is newer"
sql "SYSTEM START CLEANUP lost"
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/deduplication_hashes'") == 1 ]] && break
    sleep 0.1
done
insert lost same "1, 100"
show_rows lost

echo "-- the recovered table has one of the two inserts and knows its token"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "ATTACH TABLE found UUID '$(sql "SELECT generateUUIDv4()")' (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1')
    PARTITION BY p ORDER BY k SETTINGS $settings"
sql "SYSTEM RESTORE REPLICA found FORCE"
insert found same "1, 100"
show_rows found
sql "SELECT partition_id, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = 'found'"

echo "-- the error does not say that the rows are there"
attach="ALTER TABLE found ATTACH PART '$(sql "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'found'")'
    SETTINGS allow_attach_unconfirmed_parts = 1"
sql "$attach" | grep -oE "INSERT_WAS_DEDUPLICATED|The table (probably )?has (the )?rows|It can also be a second insert of the same data" | sort -u
sql "$attach, deduplicate_insert = 'disable'"
show_rows found
