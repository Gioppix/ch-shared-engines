#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table is recovered while an update is not applied to its parts. The recovered table has the update, keeps servers away that do not know
# lightweight updates, and takes further ones.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_lightweight_update 1 -q "$1" 2>&1
}

function show()
{
    sql "SELECT groupArray((k, v)) FROM (SELECT k, v FROM t ORDER BY k)"
}

function show_format()
{
    sql "SELECT extractAll(value, 'feature: ([a-z ]+)') FROM system.zookeeper WHERE path = '$path' AND name = 'format'"
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/lightweight_updates'"
}

sql "CREATE TABLE t (k UInt64, v UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY k % 2 ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, enable_block_number_column = 1,
        enable_block_offset_column = 1, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO t SELECT number, number FROM numbers(6)"
sql "UPDATE t SET v = v + 10 WHERE k < 4"
sql "UPDATE t SET v = v * 2 WHERE k = 3"
sql "DELETE FROM t WHERE k = 5 SETTINGS lightweight_delete_mode = 'lightweight_update_force'"
show
show_format

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'"
for _ in {1..600}; do
    [[ $(sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 't'") == 1 ]] && break
    sleep 0.1
done
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "SYSTEM RESTORE REPLICA t FORCE"

echo "-- recovered"
show
show_format
sql "UPDATE t SET v = v + 1 WHERE k >= 3"
show

echo "-- merged"
sql "ALTER TABLE t MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"
sql "SELECT groupArray((k, v)) FROM (SELECT k, v FROM t ORDER BY k) SETTINGS apply_patch_parts = 0"
show

sql "SYSTEM STOP MERGES t"
