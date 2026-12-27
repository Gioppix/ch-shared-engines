#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An ALTER that changes the type of one column and renames another one links the files of the renamed column into the new wide part. They
# were lost if the change came first, and so were the sizes of a Nested, which its columns share. The result has to be the same as with
# one ALTER for each command. The test compares all values and not a sum, because a sum can be answered from the statistics of the part.

wide="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0"
packed="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 1000000000, min_rows_for_full_part_storage = 1000000"
compact="min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0"

number=0

function values()
{
    echo "(SELECT toString(groupArray(tuple(*))) FROM (SELECT * FROM $1 ORDER BY k))"
}

# Arguments: the engine, the settings of the table, the commands.
function check()
{
    local engine=$1 settings=$2 table command commands
    shift 2
    number=$((number + 1))
    commands=$(printf ", %s" "$@")
    commands=${commands:2}

    for table in one_$number many_$number; do
        echo "CREATE TABLE $table (k UInt64, a UInt64, b UInt32, lc LowCardinality(String), \`n.x\` Array(UInt8), \`n.y\` Array(String), d String, e String)
            ENGINE = ${engine//TABLE/$table} ORDER BY k SETTINGS $settings;
            INSERT INTO $table SELECT number, number + 100, number + 200, toString(number % 3), range(number),
                arrayMap(x -> 'v' || toString(x), range(number)), 'd' || toString(number), 'e' || toString(number) FROM numbers(5);"
    done
    echo "ALTER TABLE one_$number $commands;"
    for command in "$@"; do echo "ALTER TABLE many_$number $command;"; done

    # Opened again, the part has only what is in its files.
    echo "DETACH TABLE one_$number; ATTACH TABLE one_$number;
        SELECT '$commands', $(values one_$number) = $(values many_$number);
        CHECK TABLE one_$number SETTINGS check_query_single_value_result = 1;
        DROP TABLE one_$number SYNC; DROP TABLE many_$number SYNC;"
}

{
    echo "SELECT '-- wide';"
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "RENAME COLUMN a TO g"
    check "MergeTree" "$wide" "RENAME COLUMN a TO g" "MODIFY COLUMN b UInt64"
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "RENAME COLUMN a TO g" "RENAME COLUMN lc TO s"
    # The old type has a file that the new one does not have.
    check "MergeTree" "$wide" "MODIFY COLUMN lc String" "RENAME COLUMN a TO g"
    # The new name was the one of another column.
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "DROP COLUMN d" "RENAME COLUMN e TO d"
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "DROP COLUMN lc" "RENAME COLUMN e TO lc"
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "RENAME COLUMN lc TO s" "RENAME COLUMN a TO lc"
    # Shared sizes.
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "RENAME COLUMN n.x TO n.z"
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "DROP COLUMN n.y" "RENAME COLUMN n.x TO n.z"
    check "MergeTree" "$wide" "RENAME COLUMN n.x TO n.z" "DROP COLUMN n.y" "MODIFY COLUMN b UInt64"
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "CLEAR COLUMN n.y" "RENAME COLUMN n.x TO n.z"
    check "MergeTree" "$wide" "MODIFY COLUMN b UInt64" "MODIFY COLUMN lc String" "RENAME COLUMN n.x TO n.z" "RENAME COLUMN n.y TO n.w"
    check "MergeTree" "$wide" "MODIFY COLUMN n.y Array(LowCardinality(String))" "RENAME COLUMN n.x TO n.z"
    check "MergeTree" "$wide" "MODIFY COLUMN n.y String" "MODIFY COLUMN b UInt64" "RENAME COLUMN n.x TO n.z"

    for name in packed compact; do
        echo "SELECT '-- $name';"
        check "MergeTree" "${!name}" "MODIFY COLUMN b UInt64" "RENAME COLUMN a TO g"
        check "MergeTree" "${!name}" "MODIFY COLUMN b UInt64" "DROP COLUMN n.y" "RENAME COLUMN n.x TO n.z"
    done

    echo "SELECT '-- replicated';"
    replicated="ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/TABLE', '1')"
    check "$replicated" "$wide" "MODIFY COLUMN b UInt64" "RENAME COLUMN a TO g"
    check "$replicated" "$wide" "MODIFY COLUMN b UInt64" "DROP COLUMN n.y" "RENAME COLUMN n.x TO n.z"
} | $CLICKHOUSE_CLIENT --mutations_sync 2 --alter_sync 2
