#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

# Some changes of a type rewrite nothing, such as another time zone. If a key contains the result of an expression with the column, the old
# parts are in the wrong order or partition afterwards, and queries do not find their rows.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --alter_sync 2 --mutations_sync 2 \
        --allow_suspicious_low_cardinality_types 1 -q "$1" 2>&1
}

# Arguments: name, columns after `k`, partition key, sorting key and optional clauses, values for row `number`, change of type, condition.
# The condition is asked with the indexes and without them.
function check()
{
    sql "CREATE TABLE $1 (k UInt64, $2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') PARTITION BY $3 ORDER BY $4
        SETTINGS storage_policy = 's3_cache', index_granularity = 2${8:-}"
    sql "INSERT INTO $1 (k, ${2%% *}) SELECT number, $5 FROM numbers(96)"
    local result
    if result=$(sql "ALTER TABLE $1 MODIFY COLUMN $6"); then
        echo "$1: ok"
    else
        echo "$1: $(grep -oE '\([A-Z_]{8,}\)' <<< "$result" | tail -n 1)"
    fi
    # Loading a part compares the partition ID in its name with the one of its value.
    sql "DETACH TABLE $1"
    sql "ATTACH TABLE $1"
    # Not earlier, because some changes have a mutation.
    sql "SYSTEM STOP MERGES $1"
    sql "INSERT INTO $1 (k, ${2%% *}) SELECT number, $5 FROM numbers(96)"
    sql "SELECT (SELECT count() FROM $1 WHERE $7), countIf($7), uniqExact(_partition_id) FROM $1"
}

hours="toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600"

echo "-- refused: a key contains an expression with the column"
check zone "d DateTime('UTC')" "tuple()" "(toHour(d), k)" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5"
check zone_reverse "d DateTime('UTC')" "tuple()" "(toHour(d) DESC, k)" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5"
check zone_nested "t Tuple(d DateTime('UTC'), x UInt8)" "tuple()" "(toHour(t.d), k)" "($hours, 1)" "t Tuple(d DateTime('Asia/Tokyo'), x UInt8)" "toHour(t.d) = 5"
check zone_partition "d DateTime('UTC')" "toDate(d)" "k" "$hours" "d DateTime('Asia/Tokyo')" "toDate(d) = '2026-01-02'"
check zone_primary "d DateTime('UTC')" "tuple()" "(toHour(d), k) PRIMARY KEY toHour(d)" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5"
check zone_sample "d DateTime('UTC')" "tuple()" "k SAMPLE BY toHour(d)" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5" ", compatibility_allow_sampling_expression_not_in_primary_key = 1"
check bool "b UInt8" "tuple()" "(toString(b), k)" "number % 2" "b Bool" "toString(b) = '1'"
check array "c Array(UInt8)" "tuple()" "(toString(c[1]), k)" "[number % 2]" "c Array(Bool)" "toString(c[1]) = '1'"
check enum_name "e Enum8('a' = 1, 'b' = 2)" "tuple()" "(toString(e), k)" "1 + number % 2" "e Enum8('x' = 1, 'b' = 2)" "toString(e) = 'b'"
check enum_number "e Enum8('a' = 1, 'b' = 2)" "tuple()" "(toString(e), k)" "1 + number % 2" "e Int8" "toString(e) = 'b'"
check beside_mutation "t Tuple(e Enum8('b' = 1, 'a' = 2), x UInt8)" "tuple()" "(toString(t.e), k)" "(1 + number % 2, 1)" "t Tuple(e Int8, x UInt16)" "toString(t.e) = 'b'"

echo "-- refused: another partition ID"
check day "d Date" "d" "k" "toDate('2026-01-01') + number % 3" "d UInt16" "toUInt16(d) = toUInt16(toDate('2026-01-02'))"
check day_low_cardinality "d LowCardinality(Date)" "d" "k" "toDate('2026-01-01') + number % 3" "d Date" "d = '2026-01-02'"
check day_of_string "t Tuple(s LowCardinality(String), x UInt8)" "toDate(t.s)" "k" "(toString(toDate('2026-01-01') + number % 3), 1)" "t Tuple(s String, x UInt8)" "toDate(t.s) = '2026-01-02'"
check address_of_string "t Tuple(s String, x UInt8)" "toIPv4(t.s)" "k" "('10.0.0.' || toString(number % 3), 1)" "t Tuple(s LowCardinality(String), x UInt8)" "toIPv4(t.s) = toIPv4('10.0.0.1')"

echo "-- refused: a TTL depends on the column"
check row_ttl "d DateTime('UTC')" "tuple()" "k TTL toDate(d) + INTERVAL 100 YEAR" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5"
check column_ttl "d DateTime('UTC'), v UInt8 TTL toDate(d) + INTERVAL 100 YEAR" "tuple()" "k" "$hours" "d DateTime('Asia/Tokyo')" "toHour(d) = 5"

echo "-- possible: the key contains the column itself, or only another column depends on it"
check zone_column "d DateTime('UTC')" "tuple()" "(d, k)" "$hours" "d DateTime('Asia/Tokyo')" "d = toDateTime('2026-01-01 05:00:00', 'UTC')"
check zone_column_partition "d DateTime('UTC')" "d" "k" "toDateTime('2026-01-01 00:00:00', 'UTC') + number % 3" "d DateTime('Asia/Tokyo')" "d = toDateTime('2026-01-01 00:00:01', 'UTC')"
check enum "e Enum8('a' = 1, 'b' = 2)" "e" "(e, k)" "1 + number % 2" "e Enum8('a' = 1, 'b' = 2, 'c' = 3)" "e = 'b'"
check enum_in_expression "e Enum8('a' = 1, 'b' = 2)" "toString(e)" "(toString(e), k)" "1 + number % 2" "e Enum8('a' = 1, 'b' = 2, 'c' = 3)" "toString(e) = 'b'"
check other_part_of_tuple "t Tuple(d DateTime('UTC'), x DateTime('UTC'))" "tuple()" "(toHour(t.d), k)" "($hours, 0)" "t Tuple(d DateTime('UTC'), x DateTime('Asia/Tokyo'))" "toHour(t.d) = 5"
check low_cardinality "t Tuple(s LowCardinality(String), x UInt8)" "tuple()" "(upper(t.s), k)" "(toString(number % 2), 1)" "t Tuple(s String, x UInt16)" "upper(t.s) = '1'"
check materialized "d DateTime('UTC'), h UInt8 MATERIALIZED toHour(d)" "tuple()" "(h, k)" "$hours" "d DateTime('Asia/Tokyo')" "h = 5"
