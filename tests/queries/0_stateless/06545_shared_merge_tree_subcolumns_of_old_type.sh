#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `a = ''` and `length(a)` read only the subcolumn `a.size`. As long as the mutation of `MODIFY COLUMN` has not reached a part, the column
# has the old type there, which may not have this subcolumn. The answers must be those of the converted column.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --alter_sync 0 --mutations_sync 0 -q "$1" 2>&1
}

number=0

function section() { sed -n "/^#$1\$/,/^#/p" <<< "$result" | grep -v '^#'; }

# Old type, new type, values, columns with one condition each.
function check()
{
    local parts settings table list queries result before converted after
    local old=$1 new=$2 values=$3
    shift 3
    list=$(printf ', countIf(%s)' "$@")
    # In one query, the condition of `countIf` also needs other subcolumns. In `PREWHERE` it is alone.
    queries="SELECT count() $list FROM TABLE"
    for condition in "$@"; do
        queries+="; SELECT count(), sum(k) FROM TABLE PREWHERE $condition; SELECT count(), min(a) = max(a) FROM TABLE WHERE $condition"
    done

    for parts in wide packed compact; do
        case $parts in
            wide) settings="min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0" ;;
            packed) settings="min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 1000000000" ;;
            compact) settings="min_bytes_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0" ;;
        esac
        number=$((number + 1))
        table="types_$number"
        # One session, because each start of a client takes time. The `DELETE` waits for the mutation, and changes no row.
        result=$(sql "CREATE TABLE $table (k UInt64, a $old) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$table', '1') ORDER BY k
                SETTINGS storage_policy = 's3_cache', min_rows_for_wide_part = 0, min_rows_for_full_part_storage = 0, $settings, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
            INSERT INTO $table SELECT number, $values FROM numbers(100);
            ALTER TABLE $table MODIFY COLUMN a $new;
            SELECT '#before';
            ${queries//TABLE/$table};
            SET optimize_functions_to_subcolumns = 0;
            SELECT '#converted';
            ${queries//TABLE/$table};
            SET optimize_functions_to_subcolumns = 1;
            SELECT '#pending';
            SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$table' AND NOT is_done;
            ALTER TABLE $table MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
            ALTER TABLE $table DELETE WHERE 0 SETTINGS mutations_sync = 2;
            SELECT '#after';
            ${queries//TABLE/$table}")
        before=$(section before)
        converted=$(section converted)
        after=$(section after)
        [ "$(section pending)" == 1 ] || echo "$table: the mutation is not pending"
        if [ "$before" == "$after" ] && [ "$converted" == "$after" ]; then
            echo "$old -> $new, $parts: $(head -n 1 <<< "$after" | tr '\t' ' ')"
        else
            echo "$old -> $new, $parts: DIFFERENT"
            echo "$result" | cut -c 1-200 | head -n 40
        fi
    done
}

STRING=("a = ''" "a != ''" "empty(a)" "length(a) = 2")

check "UInt64" "String" "number" "${STRING[@]}"
check "DateTime('UTC')" "String" "number" "${STRING[@]}"
check "FixedString(4)" "String" "number % 10 = 9 ? '' : toString(number)" "${STRING[@]}"
check "LowCardinality(String)" "String" "number % 10 = 9 ? '' : toString(number)" "${STRING[@]}"
check "Array(UInt64)" "String" "[number, 1]" "${STRING[@]}"
check "UInt64" "Nullable(String)" "number" "${STRING[@]}" "a IS NULL" "a.null = 0"
check "Nullable(UInt64)" "Nullable(String)" "number % 10 = 9 ? NULL : number" "${STRING[@]}" "a IS NULL"
check "Array(UInt64)" "Array(String)" "number % 10 = 9 ? [] : [number, 1]" "empty(a)" "length(a) = 2" "a[1] = '12'"
check "Array(UInt64)" "Array(Nullable(String))" "number % 10 = 9 ? [] : [number, 1]" "empty(a)" "length(a) = 2" "a.null = [0, 0]"
check "Map(String, UInt64)" "Map(String, String)" "map('x', number)" "a['x'] = '12'" "length(a) = 1" "has(a.values, '12')"
check "Tuple(x UInt64, y UInt64)" "Tuple(x String, y UInt64)" "(number, 1)" "a.x = ''" "a.x = '12'" "length(a.x) = 2" "a.y = 1"

echo "-- a column of a Nested"
sql "CREATE TABLE nested (k UInt64, n Nested(a UInt64, b UInt64)) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/nested', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO nested SELECT number, number % 10 = 9 ? [] : [number, 1], number % 10 = 9 ? [] : [number, 2] FROM numbers(100)"
sql "ALTER TABLE nested ADD COLUMN n.c Array(String)"
sql "ALTER TABLE nested MODIFY COLUMN n.a Array(Nullable(String))"
for optimize in 0 1; do
    sql "SELECT countIf(length(n.a) = 2), countIf(n.a[1] = '12'), countIf(n.a.null = [0, 0]), countIf(length(n.c) = 2), countIf(n.c = ['', '']), sum(length(n.b)) FROM nested SETTINGS optimize_functions_to_subcolumns = $optimize"
    sql "SELECT count() FROM nested WHERE n.a.null = [0, 0] SETTINGS optimize_functions_to_subcolumns = $optimize"
done

# The tables stay for the comparison with the object storage. A merge would disturb the failpoints of a later test.
sql "$(for i in $(seq "$number"); do echo "SYSTEM STOP MERGES types_$i;"; done) SYSTEM STOP MERGES nested"
