#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Lightweight updates of tables that can be recovered from the object storage: they return when their entries are there, and what is there
# leads to the same table as the one in Keeper. The second part is compared by the audit after the test.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --enable_lightweight_update 1 -q "$1" 2>&1
}

# Entries of the log are counted, so nobody may remove old ones.
function create()
{
    sql "CREATE TABLE $1 (k UInt64, v UInt64) ENGINE = SharedMergeTree('$root/$1', '1') PARTITION BY k % 2 ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = $2, enable_block_number_column = 1, enable_block_offset_column = 1,
            cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
    sql "INSERT INTO $1 SELECT number, number FROM numbers(10)"
}

function get_position()
{
    sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root/$1' AND name = 'recovery'"
}

function get_last_entry()
{
    sql "SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$root/$1/log' AND value LIKE '%type: ${2:-}%'"
}

function check_waited()
{
    local last
    last=$(get_last_entry a update)
    [[ $last -gt 0 && $(get_position a) -ge $last ]] || echo "the entry $last is not in the object storage"
}

echo "-- each statement waits for its entry"
# With such a long period, no delta is written by itself.
create a 10000
sql "SYSTEM STOP MERGES a"
sql "UPDATE a SET v = v + 100 WHERE k < 3"
check_waited
sql "ALTER TABLE a UPDATE v = v + 1000 WHERE k = 5 SETTINGS alter_update_mode = 'lightweight_force'"
check_waited
sql "DELETE FROM a WHERE k = 9 SETTINGS lightweight_delete_mode = 'lightweight_update_force'"
check_waited
sql "UPDATE a SET v = 0 WHERE k = 1000"
sql "SELECT count(), sum(v) FROM a"
sql "SELECT countIf(value LIKE '%type: update\n%'), countIf(value LIKE '%type: mutation\n%') FROM system.zookeeper WHERE path = '$root/a/log'"

echo "-- the state of a table with updates that are applied, and with others that wait beside a RENAME COLUMN"
create b 1
sql "UPDATE b SET v = v + 100 WHERE k < 3"
sql "ALTER TABLE b ADD COLUMN c UInt64 DEFAULT 7"
sql "UPDATE b SET c = 8 WHERE k = 4"
sql "OPTIMIZE TABLE b FINAL"
sql "SYSTEM STOP MERGES b"
sql "UPDATE b SET v = v + 1000 WHERE k = 5"
sql "ALTER TABLE b RENAME COLUMN v TO w SETTINGS alter_sync = 0, mutations_sync = 0"
sql "UPDATE b SET w = w + 1 WHERE k = 6"
sql "SELECT count(), sum(w), sum(c) FROM b"
last=$(get_last_entry b)
for _ in {1..600}; do
    [[ $(get_position b) -ge $last ]] && break
    sleep 0.1
done
[[ $(get_position b) -ge $last ]] || echo "the entry $last is not in the object storage"
