#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Some changes of a type rewrite nothing, such as another time zone. If a key contains the result of an expression with the column, the old
# parts are in the wrong order or partition afterwards, and queries do not find their rows.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --alter_sync 2 --mutations_sync 2 --allow_experimental_reverse_key 1 -q "$1" 2>&1
}

function get_error() { grep -oE '\([A-Z_]{8,}\)' | tail -n 1 | grep . || echo ok; }

# Arguments: name, columns after `k`, partition key, sorting key, values of the columns for the row `number`, change of the type, condition.
# The condition is asked with the indexes and without them.
function check()
{
    sql "CREATE TABLE $1 (k UInt64, $2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') PARTITION BY $3 ORDER BY $4
        SETTINGS storage_policy = 's3_cache', index_granularity = 2, allow_experimental_reverse_key = 1"
    sql "SYSTEM STOP MERGES $1"
    sql "INSERT INTO $1 (k, ${2%% *}) SELECT number, $5 FROM numbers(96)"
    echo "$1: $(sql "ALTER TABLE $1 MODIFY COLUMN $6" | get_error)"
    sql "INSERT INTO $1 (k, ${2%% *}) SELECT number, $5 FROM numbers(96)"
    sql "SELECT (SELECT count() FROM $1 WHERE $7), countIf($7), uniqExact(_partition_id) FROM $1"
}

hours="toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600"

echo "-- refused: a key contains an expression with the column"
check zone "d DateTime('UTC')" "tuple()" "(toHour(d), k)" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5"
check zone_reverse "d DateTime('UTC')" "tuple()" "(toHour(d) DESC, k)" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5"
check zone_nested "t Tuple(d DateTime('UTC'), x UInt8)" "tuple()" "(toHour(t.d), k)" "($hours, 1)" "t Tuple(d DateTime('Asia/Tokyo'), x UInt8)" "toHour(t.d) = 5"
check zone_partition "d DateTime('UTC')" "toDate(d)" "k" "$hours" "d DateTime('Asia/Tokyo')" "toDate(d) = '2026-01-02'"
check bool "b UInt8" "tuple()" "(toString(b), k)" "number % 2" "b Bool" "toString(b) = '1'"
check array "c Array(UInt8)" "tuple()" "(toString(c[1]), k)" "[number % 2]" "c Array(Bool)" "toString(c[1]) = '1'"

echo "-- refused: another partition ID"
check day "d Date" "d" "k" "toDate('2026-01-01') + number % 3" "d UInt16" "d = toDate('2026-01-02')"

echo "-- possible: the key contains the column itself, or only another column depends on it"
check zone_column "d DateTime('UTC')" "tuple()" "(d, k)" "$hours" "d DateTime('Asia/Tokyo')" "d = toDateTime('2026-01-01 05:00:00', 'UTC')"
check zone_column_partition "d DateTime('UTC')" "d" "k" "toDateTime('2026-01-01 00:00:00', 'UTC') + number % 3" "d DateTime('Asia/Tokyo')" "d = toDateTime('2026-01-01 00:00:01', 'UTC')"
check enum "e Enum8('a' = 1, 'b' = 2)" "e" "(e, k)" "1 + number % 2" "e Enum8('a' = 1, 'b' = 2, 'c' = 3)" "e = 'b'"
check other_part_of_tuple "t Tuple(d DateTime('UTC'), x DateTime('UTC'))" "tuple()" "(toHour(t.d), k)" "($hours, 0)" "t Tuple(d DateTime('UTC'), x DateTime('Asia/Tokyo'))" "toHour(t.d) = 5"
check materialized "d DateTime('UTC'), h UInt8 MATERIALIZED toHour(d)" "tuple()" "(h, k)" "$hours" "d DateTime('Asia/Tokyo')" "h = 5"
