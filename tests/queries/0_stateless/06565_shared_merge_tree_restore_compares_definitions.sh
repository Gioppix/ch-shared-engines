#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RESTORE takes the parts as they are. If the table reads them in another way, queries return wrong rows. So the definitions are compared.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 2 --alter_sync 2 -q "$1" 2>&1 < /dev/null
}

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

function result()
{
    grep -oE "RESTORED|has the column [a-z]+, which|has the type .* in the table|The [a-z]+ key of the table|is \([^)]*\)+, but in the backup it is \([^)]*\)+|does not fit the granularity|with different partitions|\([A-Z_]+\)$" |
        sort -u | paste -sd ' '
}

# The name, the table in the backup, the rows, and any number of tables into which it is restored.
i=0
function check()
{
    i=$((i + 1))
    echo "-- $1"
    sql "CREATE TABLE source$i $2"
    sql "INSERT INTO source$i $3"
    sql "BACKUP TABLE source$i TO $(backup $i)" | cut -f 2
    local j=0 definition arguments
    for definition in "${@:4}"; do
        j=$((j + 1))
        definition="${definition/ENGINE = /ENGINE = Shared}"
        # The path and the replica come before the other arguments of the engine.
        arguments="'$path/t$i$j', '1'"
        if [[ $definition == *MergeTree\(* ]]; then
            definition="${definition/MergeTree(/MergeTree($arguments, }"
        else
            definition="${definition/MergeTree/MergeTree($arguments)}"
        fi
        sql "CREATE TABLE t$i$j $definition ${settings:-SETTINGS} storage_policy = 's3_cache'" || exit 1
        sql "RESTORE TABLE source$i AS t$i$j FROM $(backup $i) SETTINGS allow_different_table_def = 1" | result
        sql "SELECT count(), sum(cityHash64(*)) = (SELECT sum(cityHash64(*)) FROM source$i) FROM t$i$j SETTINGS enable_filesystem_cache = 0"
    done
}

columns="(s String) ENGINE = MergeTree ORDER BY s"
settings="SETTINGS index_granularity = 1000," check "a part without adaptive granularity" "$columns SETTINGS index_granularity = 1000, index_granularity_bytes = 0, min_bytes_for_wide_part = 0" \
    "SELECT toString(number) FROM numbers(10000)" "$columns"
settings="SETTINGS index_granularity = 8192," check "another granularity" "$columns SETTINGS index_granularity = 1000, index_granularity_bytes = 0, min_bytes_for_wide_part = 0" \
    "SELECT toString(number) FROM numbers(10000)" "$columns"

check "another time zone" "(k UInt64, d DateTime('UTC')) ENGINE = MergeTree PARTITION BY toYYYYMMDD(d) ORDER BY (toHour(d), k)" \
    "SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + 60 * number FROM numbers(2880)" \
    "(k UInt64, d DateTime('Asia/Tokyo')) ENGINE = MergeTree PARTITION BY toYYYYMMDD(d) ORDER BY (toHour(d), k)"

check "another primary key" "(a UInt64, b UInt64) ENGINE = MergeTree PRIMARY KEY a ORDER BY (a, b)" "SELECT number % 10, number FROM numbers(1000)" \
    "(a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b)" "(a UInt64, b UInt64) ENGINE = MergeTree PRIMARY KEY a ORDER BY (a, b)"

columns="(k UInt64, s Int8, v UInt64, w UInt64) ENGINE = VersionedCollapsingMergeTree(s"
check "the version sorts the rows" "$columns, v) ORDER BY k" "SELECT number % 10, 1, number, number % 3 FROM numbers(100)" \
    "$columns, v) ORDER BY k" "$columns, w) ORDER BY k"

check "a column is missing" "(k UInt64, c UInt64) ENGINE = MergeTree ORDER BY k" "VALUES (1, 10)" "(k UInt64) ENGINE = MergeTree ORDER BY k"

echo "-- a part can have an older type than its table"
sql "CREATE TABLE e UUID '$(sql "SELECT generateUUIDv4()")' (k UInt64, e Enum8('a' = 1)) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO e VALUES (1, 'a')"
sql "ALTER TABLE e MODIFY COLUMN e Enum8('a' = 1, 'b' = 2)"
sql "INSERT INTO e VALUES (2, 'b')"
sql "BACKUP TABLE e TO $(backup e)" | cut -f 2
sql "RESTORE TABLE e AS f FROM $(backup e)" | result
sql "SELECT * FROM f ORDER BY k"

echo "-- two replicas in one RESTORE"
for r in 1 2; do
    sql "CREATE TABLE r$r (k UInt64) ENGINE = SharedMergeTree('$path/r', '$r') PARTITION BY k % 2 ORDER BY k SETTINGS storage_policy = 's3_cache'"
done
sql "INSERT INTO r1 SELECT number FROM numbers(10)"
sql "BACKUP TABLE r1, TABLE r2 TO $(backup r)" | cut -f 2
sql "TRUNCATE TABLE r1"
sql "RESTORE TABLE r1 PARTITION '0', TABLE r2 PARTITION '1' FROM $(backup r)" | result
sql "SELECT count(), sum(k) FROM r1 SETTINGS select_sequential_consistency = 1"
sql "RESTORE TABLE r1, TABLE r2 FROM $(backup r)" | result
sql "SELECT count(), sum(k) FROM r1 SETTINGS select_sequential_consistency = 1"
# The tables stay, so that the audit finds the record of each object.
