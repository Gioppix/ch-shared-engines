#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Queries do not see an insert of another server while its parts are being loaded. The limits for the size of what is dropped count it already.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 \
        --max_block_size 65536 --max_insert_block_size 65536 -q "$1" 2>&1
}

function get_error()
{
    sql "$1" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_load_new_part_pause"' EXIT

for replica in 1 2; do
    sql "CREATE TABLE t_$replica (p UInt8, s String) ENGINE = SharedMergeTree('$path', '$replica') PARTITION BY p ORDER BY tuple()
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_max_bytes_of_new_part_to_load = 4194304,
            shared_merge_tree_max_loading_delay_ms = 600000"
done
sql "INSERT INTO t_1 VALUES (1, 'small')"
sql "SYSTEM SYNC REPLICA t_2"
sql "SELECT count() FROM t_2"
sql "SYSTEM ENABLE FAILPOINT smt_load_new_part_pause"
sql "INSERT INTO t_1 SELECT 2, hex(sipHash128(number)) FROM numbers(10000)"
sql "SYSTEM WAIT FAILPOINT smt_load_new_part_pause PAUSE"
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.virtual_parts WHERE database = currentDatabase() AND table = 't_2' AND rows > 0") == 2 ]] && break
    sleep 0.1
done

echo "-- the large insert is not visible yet"
sql "SELECT count() FROM t_2"
get_error "DROP TABLE t_2 SYNC SETTINGS max_table_size_to_drop = 100000"
get_error "TRUNCATE TABLE t_2 SETTINGS max_table_size_to_drop = 100000"
get_error "ALTER TABLE t_2 DROP PARTITION 2 SETTINGS max_partition_size_to_drop = 100000"
sql "SELECT count() FROM t_2"

echo "-- when it is loaded"
sql "SYSTEM DISABLE FAILPOINT smt_load_new_part_pause"
sql "SYSTEM SYNC REPLICA t_2"
sql "SELECT count() FROM t_2"
