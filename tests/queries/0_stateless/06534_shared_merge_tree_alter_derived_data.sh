#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: compares the answers after each of many mutations

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Parts contain data that was calculated from their columns: projections, indexes and statistics. After an `ALTER` none of it may answer for a
# column that has other values now. Every query has to give the same result with and without them.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --alter_sync "${sync:-2}" --mutations_sync "${sync:-2}" --use_statistics 1 -q "$1" 2>&1
}

function get_error() { grep -oE '\([A-Z_]{8,}\)' | tail -n 1; }

function create()
{
    sql "CREATE TABLE $1 (k UInt64, a Int64, b Int64, c Int64, $3) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')
        ORDER BY k SETTINGS storage_policy = 's3_cache', index_granularity = 10, add_minmax_index_for_numeric_columns = 1, auto_statistics_types = 'basic, uniq_v2, tdigest',
            $2" > /dev/null
}

# Queries over the columns $3... of the table $1, with all of the derived data and without any. $2 says when.
function queries()
{
    local table=$1 phase=$2 mode settings column
    for column in "${@:3}"; do
        for mode in with without; do
            settings="min_marks_per_part_to_load_statistics = 0"
            [[ $mode == without ]] && settings="use_skip_indexes = 0, use_skip_indexes_on_data_read = 0, optimize_use_projections = 0,
                optimize_use_implicit_projections = 0, optimize_trivial_count_query = 0, use_statistics = 0, use_statistics_for_part_pruning = 0,
                use_statistics_for_min_max_aggregation = 0, use_statistics_for_sum_avg_aggregation = 0"
            echo "SELECT '$phase', '$column', '$mode', * FROM (
                SELECT 'min' AS name, toString(min($column)) AS value FROM $table UNION ALL SELECT 'max', toString(max($column)) FROM $table
                UNION ALL SELECT 'sum', toString(sum($column)) FROM $table UNION ALL SELECT 'low', toString(count()) FROM $table WHERE $column < 50
                UNION ALL SELECT 'high', toString(count()) FROM $table WHERE $column > 1050 UNION ALL SELECT 'one', toString(count()) FROM $table WHERE $column = 1007
                UNION ALL SELECT 'zero', toString(count()) FROM $table WHERE $column = 0 UNION ALL SELECT 'rows', toString(sum(cityHash64(k, $column))) FROM $table)
                ORDER BY ALL SETTINGS $settings;"
        done
    done
}

# Each `ALTER` in turn, before its mutation has reached the parts, after it, after the table was attached again, and after a merge.
# It is one session, because each start of a client takes time.
function check()
{
    local table=$1 alter=$2 result with without
    shift 2
    echo "$alter"
    result=$(sql "ALTER TABLE $table MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 1;
        SET alter_sync = 0, mutations_sync = 0;
        ALTER TABLE $table $alter;
        INSERT INTO $table (k) SELECT 1000 + number FROM numbers(20);
        $(queries "$table" before "$@")
        SET alter_sync = 2, mutations_sync = 2;
        ALTER TABLE $table MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
        ALTER TABLE $table DELETE WHERE 0;
        $(queries "$table" after "$@")
        DETACH TABLE $table SYNC;
        ATTACH TABLE $table;
        $(queries "$table" attached "$@")
        OPTIMIZE TABLE $table FINAL;
        $(queries "$table" merged "$@")")
    with=$(echo "$result" | grep -P '\twith\t' | cut -f 1,2,4,5)
    without=$(echo "$result" | grep -P '\twithout\t' | cut -f 1,2,4,5)
    # Errors.
    echo "$result" | grep -vP '\twith(out)?\t'
    if [[ "$with" == "$without" ]]; then
        # One line for each phase, with the bounds of each column.
        echo "$with" | grep -P '\t(min|max)\t' | paste - - | awk '{ line[$1] = line[$1] ", " $2 " " $8 ".." $4; if (!seen[$1]++) order[++n] = $1 }
            END { for (i = 1; i <= n; i++) print order[i] ": same" line[order[i]] }'
    else
        echo DIFFERENT
        diff <(echo "$with") <(echo "$without")
    fi
}

function check_layout()
{
    local table=$1
    echo "-- $table"
    create "$table" "$2" "INDEX ib b TYPE minmax GRANULARITY 1"
    sql "INSERT INTO $table SELECT number, number, 1000 + number, 2000 + number FROM numbers(100)"
    sql "INSERT INTO $table SELECT 100 + number, number, 1000 + number, 2000 + number FROM numbers(100)"

    check "$table" "DROP COLUMN a" b c
    check "$table" "ADD COLUMN a Int64 DEFAULT 5000 + k" a b c
    check "$table" "DROP COLUMN a" b c
    check "$table" "RENAME COLUMN c TO a" a b
    check "$table" "ADD COLUMN c Int64 DEFAULT -k" a b c
    check "$table" "RENAME COLUMN b TO d" a c d
    check "$table" "ADD COLUMN b Int64 DEFAULT 7000 + k" a b c d
    check "$table" "CLEAR COLUMN d" a b d
    check "$table" "MODIFY COLUMN a Int8" a b
    check "$table" "CLEAR COLUMN c" a b c
    check "$table" "MODIFY COLUMN c Int64 DEFAULT 9000 + k" a b c
    check "$table" "MATERIALIZE COLUMN c" a b c

    # The index and the projection contain the stored values. Then the column gets the values of its new expression.
    sql "ALTER TABLE $table MODIFY COLUMN a Int8 MATERIALIZED k % 50"
    sql "ALTER TABLE $table ADD INDEX ia a TYPE minmax GRANULARITY 1, ADD PROJECTION pa (SELECT k, a ORDER BY a)"
    sql "ALTER TABLE $table MATERIALIZE INDEX ia, MATERIALIZE PROJECTION pa"
    check "$table" "MATERIALIZE COLUMN a" a b c
}

# At the same time, because this is most of the test.
check_layout packed "min_bytes_for_full_part_storage = 1000000000" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-packed" &
check_layout wide "min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0" \
    > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-wide" &
wait
for table in packed wide; do
    cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-$table"
    rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-$table"
done

echo "-- an index over an alias"
sql "CREATE TABLE alias (k UInt64, b Int64, w Int64 ALIAS b + 1, INDEX iw w TYPE minmax GRANULARITY 1) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/alias', '1')
    ORDER BY k SETTINGS storage_policy = 's3_cache', index_granularity = 10"
sql "INSERT INTO alias SELECT number, number FROM numbers(100)"
check alias "UPDATE b = b + 1000 WHERE 1" b w
check alias "MODIFY COLUMN b Int8" b w
check alias "CLEAR COLUMN b" b w

echo "-- refused"
sql "CREATE TABLE refused (k UInt64, a Int64, b Int64, c Int64, d DateTime DEFAULT now(), e DateTime ALIAS d, v Int64 DEFAULT a + 1, w Int64 ALIAS b + 1, m Int64 MATERIALIZED b + 1,
        INDEX ib b TYPE minmax, INDEX iw w TYPE minmax, INDEX im m TYPE minmax, PROJECTION p (SELECT k, v ORDER BY v))
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/refused', '1') ORDER BY k TTL d + INTERVAL 1 YEAR SETTINGS storage_policy = 's3_cache'"
for alter in "DROP COLUMN c, ADD COLUMN c String" "CLEAR COLUMN c, DROP COLUMN c" "MODIFY COLUMN c Int32, RENAME COLUMN c TO x" "RENAME COLUMN c TO x, ADD COLUMN c Int64" "RENAME COLUMN c TO x, RENAME COLUMN b TO c" \
    "RENAME COLUMN c TO x, RENAME COLUMN b TO c, RENAME COLUMN x TO b" "DROP INDEX ib, ADD INDEX ib c TYPE minmax" \
    "DROP PROJECTION p, ADD PROJECTION p (SELECT k, c ORDER BY c)" "RENAME COLUMN v TO x" "MODIFY COLUMN v Int32" "CLEAR COLUMN v" "MODIFY COLUMN v DEFAULT a + 2" \
    "MODIFY COLUMN a DEFAULT 5" "MODIFY COLUMN d DateTime64(3)" "RENAME COLUMN d TO x" "MODIFY COLUMN w ALIAS b + 2" "MODIFY COLUMN w Int64 MATERIALIZED b + 1" \
    "MODIFY COLUMN m Int64 ALIAS b + 1" "MODIFY COLUMN m Int64 ALIAS b + 2" "MODIFY COLUMN m Int64 DEFAULT b + 2" "MODIFY COLUMN b DEFAULT 5" \
    "MODIFY COLUMN b Int32" "RENAME COLUMN c TO x" "MODIFY COLUMN x COMMENT 'comment'" "DROP PROJECTION p, MODIFY COLUMN v Int32" "REMOVE TTL, MODIFY COLUMN d DateTime64(3)"; do
    echo "$alter: $(sql "ALTER TABLE refused $alter" | get_error)"
done

sql "CREATE TABLE all_columns (k UInt64, a Int64, b Int64, PROJECTION p (SELECT * ORDER BY b))
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/all_columns', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
for alter in "DROP COLUMN a" "RENAME COLUMN a TO x" "CLEAR COLUMN a" "MODIFY COLUMN a String" "ADD COLUMN x Int64" "DROP PROJECTION p, DROP COLUMN a"; do
    echo "SELECT *: $alter: $(sql "ALTER TABLE all_columns $alter" | get_error)"
done

echo "-- a type that needs no mutation"
sql "CREATE TABLE time_zone (k UInt64, d DateTime('UTC'), e DateTime('UTC'), INDEX ih toHour(d) TYPE minmax GRANULARITY 1, INDEX ie e TYPE minmax GRANULARITY 1)
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/time_zone', '1') ORDER BY k SETTINGS storage_policy = 's3_cache', index_granularity = 1"
sql "INSERT INTO time_zone SELECT number, number * 3600, number * 3600 FROM numbers(24)"
for column in d e; do
    echo "$column: $(sql "ALTER TABLE time_zone MODIFY COLUMN $column DateTime('Asia/Tokyo')" | get_error)"
    for skip in 0 1; do sql "SELECT count() FROM time_zone WHERE toHour($column) = 9 SETTINGS use_skip_indexes = $skip"; done
done

sql "CREATE TABLE alias_projection (k UInt64, b Int64, w Int64 ALIAS b + 1, PROJECTION p (SELECT k, w ORDER BY w))
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/alias_projection', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
for alter in "MODIFY COLUMN w ALIAS b + 2" "MODIFY COLUMN b Int32" "CLEAR COLUMN b"; do
    echo "a projection over an alias: $alter: $(sql "ALTER TABLE alias_projection $alter" | get_error)"
done

echo "-- nothing stays for the next column with this name"
sql "CREATE TABLE same_name (k UInt64, b Int64, s String, w Int64 ALIAS b + 1)
    ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/same_name', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', index_granularity = 1, add_minmax_index_for_numeric_columns = 1"
sql "INSERT INTO same_name SELECT number, number, 'old' FROM numbers(10)"
sql "ALTER TABLE same_name DROP COLUMN w"
sql "ALTER TABLE same_name ADD COLUMN w Int64 ALIAS b + 100"
sql "ALTER TABLE same_name MODIFY COLUMN s String ALIAS 'alias'"
sql "SELECT s, count() FROM same_name GROUP BY s"
sql "ALTER TABLE same_name MODIFY COLUMN s String DEFAULT 'new'"
for skip in 0 1; do sql "SELECT count() FROM same_name WHERE w = 105 SETTINGS use_skip_indexes = $skip"; done
sql "SELECT s, count() FROM same_name GROUP BY s"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
