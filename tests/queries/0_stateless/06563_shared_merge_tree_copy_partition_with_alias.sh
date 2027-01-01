#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ALIAS` and `EPHEMERAL` columns are in no part, but defaults, indexes and projections can contain them. If two tables define them
# differently, a copied part would answer with the values of the other table.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1
}

function get_error() { grep -oE '\([A-Z_]{8,}\)' | tail -n 1 | grep . || echo ok; }

function create()
{
    local engine="SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')" settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0"
    [[ $1 == ordinary* ]] && engine="MergeTree" && settings="storage_policy = 'default'"
    sql "CREATE TABLE $1 (p UInt8, k UInt64, a UInt64, $2) ENGINE = $engine PARTITION BY p ORDER BY k SETTINGS index_granularity = 2, $settings${3:-}"
}

# The three statements, each in a partition of its own. A table of another engine cannot move its parts here.
function copy()
{
    echo "$1 -> $2: $(sql "ALTER TABLE $2 ATTACH PARTITION 1 FROM $1" | get_error) $(sql "ALTER TABLE $2 REPLACE PARTITION 2 FROM $1" | get_error)" \
        "$([[ $1 == ordinary* ]] || sql "ALTER TABLE $1 MOVE PARTITION 3 TO TABLE $2" | get_error)"
}

rows="SELECT 1 + number % 3, number, number FROM numbers(30)"

echo "-- a default that contains an EPHEMERAL or ALIAS column"
for source in ephemeral ordinary_ephemeral; do
    create "$source" "eph UInt64 EPHEMERAL 5"
    sql "INSERT INTO $source (p, k, a) $rows"
    sql "ALTER TABLE $source ADD COLUMN x UInt64 DEFAULT eph + 1"
    create "other_$source" "eph UInt64 EPHEMERAL 50, x UInt64 DEFAULT eph + 1"
    create "type_$source" "eph UInt8 EPHEMERAL 5, x UInt64 DEFAULT eph + 1"
    create "same_$source" "eph UInt64 EPHEMERAL 5, x UInt64 DEFAULT eph + 1"
    for target in other type same; do copy "$source" "${target}_$source"; done
    sql "SELECT p, count(), sum(x) FROM same_$source GROUP BY p ORDER BY p"
done
create alias "al UInt64 ALIAS a + 300"
sql "INSERT INTO alias (p, k, a) $rows"
sql "ALTER TABLE alias ADD COLUMN x UInt64 DEFAULT al + 1"
create alias_type "al UInt8 ALIAS a + 300, x UInt64 DEFAULT al + 1"
copy alias alias_type

echo "-- the statement that the message names"
for source in without_default ordinary_without_default; do
    create "$source" "b UInt64"
    sql "INSERT INTO $source (p, k, a, b) SELECT 1 + number % 3, number, number, 0 FROM numbers(30)"
    sql "ALTER TABLE $source ADD COLUMN x UInt64"
    create "to_$source" "b UInt64, x UInt64 DEFAULT 5"
    way_out=$(sql "ALTER TABLE to_$source ATTACH PARTITION 1 FROM $source" | grep -oP -m1 'Run ALTER TABLE \.\.\. \K.*(?= there first)')
    echo "$way_out"
    sql "ALTER TABLE $source $way_out"
    copy "$source" "to_$source"
    sql "SELECT count(), sum(x) FROM to_$source"
done

echo "-- an index or a projection over an ALIAS column"
number=0
for definition in "INDEX i al TYPE minmax GRANULARITY 1" "INDEX i al * 2 TYPE set(0) GRANULARITY 1" "" "PROJECTION i (SELECT k % 2, sum(al) GROUP BY k % 2)"; do
    # Without a definition, each column gets an index by itself.
    settings=", add_minmax_index_for_numeric_columns = $([[ -z $definition ]] && echo 1 || echo 0)"
    echo "${definition:-automatic}"
    number=$((number + 1))
    for source in "index_$number" "ordinary_index_$number"; do
        create "$source" "al UInt64 ALIAS a + 1${definition:+, $definition}" "$settings"
        sql "INSERT INTO $source (p, k, a) $rows"
        create "other_$source" "al UInt64 ALIAS a + 1000${definition:+, $definition}" "$settings"
        create "same_$source" "al UInt64 ALIAS a + 1${definition:+, $definition}" "$settings"
        for target in other same; do copy "$source" "${target}_$source"; done
        # From another engine, parts come without their indexes and projections, so there both copies are right.
        for target in other same; do
            for use in 0 1; do
                sql "SELECT (SELECT count() FROM ${target}_$source WHERE al = 7), (SELECT count() FROM ${target}_$source WHERE al = 1006) SETTINGS use_skip_indexes = $use;
                    SELECT k % 2 AS g, sum(al) FROM ${target}_$source GROUP BY g ORDER BY g SETTINGS optimize_use_projections = $use"
            done | tr '\n\t' '  '
            echo
        done
    done
done

echo "-- nothing in the parts depends on the ALIAS column, or only the order of the columns is another one"
create unused "al UInt64 ALIAS a + 1, x UInt64 DEFAULT a"
sql "INSERT INTO unused (p, k, a) $rows"
create unused_other "al UInt64 ALIAS a + 1000, x UInt64 DEFAULT a"
copy unused unused_other
sql "SELECT p, count(), sum(al) FROM unused_other GROUP BY p ORDER BY p"
create ordered "x UInt64, y UInt64, PROJECTION i (SELECT * ORDER BY a)"
sql "INSERT INTO ordered (p, k, a, x, y) SELECT 1 + number % 3, number, number, number + 1, number + 2 FROM numbers(30)"
create ordered_other "y UInt64, x UInt64, PROJECTION i (SELECT * ORDER BY a)"
copy ordered ordered_other
sql "SELECT k, x, y FROM ordered_other WHERE a = 7 SETTINGS optimize_use_projections = 1"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
