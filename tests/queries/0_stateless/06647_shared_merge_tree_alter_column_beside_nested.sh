#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: waits for the mutation of each `ALTER`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The columns `a.*` belong to the `Nested` structure `a`. With a column `a` beside them, a mutation that drops, clears or renames `a` can take the
# values of `a.*` along, and with an array `a.b` no part can be written any more. No `ALTER` may do that.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql() { $CLICKHOUSE_CLIENT --async_insert 0 --alter_sync 2 --mutations_sync 2 --lock_acquire_timeout 10 -q "$1" 2>&1; }

function create()
{
    sql "CREATE TABLE $1 (k UInt64, $2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = $bytes, min_rows_for_wide_part = 0, $3"
}

# Prints the error of the statement, if it has one, and the rows after it.
function alter()
{
    local error
    error=$(sql "ALTER TABLE $1 $2" | grep -oE '\([A-Z_]{8,}\)' | tail -n 1)
    echo "  $2: ${error:-done}"
    sql "SELECT * FROM $1 ORDER BY k FORMAT JSONCompactEachRow" | sed 's/^/    /'
}

for type in compact wide; do
    bytes=0
    [[ $type == compact ]] && bytes=1000000000

    echo "$type: a new column with the name of a structure"
    create "new_$type" "x UInt64, \`n.c\` Array(UInt64), \`m.s\` String" "share_nested_offsets = 1"
    sql "INSERT INTO new_$type SELECT number, number + 10, range(number + 1), toString(number + 20) FROM numbers(2)"
    alter "new_$type" "RENAME COLUMN x TO n"
    alter "new_$type" "RENAME COLUMN IF EXISTS x TO m"
    alter "new_$type" "ADD COLUMN z UInt8, RENAME COLUMN x TO n"
    alter "new_$type" "ADD COLUMN \`x.y\` Array(UInt64)"
    alter "new_$type" "ADD COLUMN z UInt8, ADD COLUMN \`z.y\` Array(UInt64)"
    alter "new_$type" "RENAME COLUMN IF EXISTS w TO n"
    alter "new_$type" "DROP COLUMN n"
    alter "new_$type" "RENAME COLUMN x TO n"
    alter "new_$type" "ADD COLUMN \`n.y\` String DEFAULT 'y'"
    alter "new_$type" "DROP COLUMN n"

    echo "$type: a table that has both already"
    create "old_$type" "a UInt64, \`a.b\` String" "share_nested_offsets = 1"
    sql "INSERT INTO old_$type SELECT number, number + 10, '[' || toString(number + 20) || ']' FROM numbers(2)"
    alter "old_$type" "DROP COLUMN a"
    alter "old_$type" "CLEAR COLUMN a"
    alter "old_$type" "CLEAR COLUMN a IN PARTITION tuple()"
    alter "old_$type" "MODIFY COLUMN a UInt64 ALIAS k"
    alter "old_$type" "RENAME COLUMN a TO y"
    alter "old_$type" "MODIFY COLUMN \`a.b\` Array(UInt64)"
    alter "old_$type" "ADD COLUMN \`a.c\` Array(UInt64)"
    alter "old_$type" "ADD COLUMN \`a.c\` String DEFAULT 'c'"
    alter "old_$type" "RENAME COLUMN \`a.b\` TO \`a.d\`"
    alter "old_$type" "UPDATE a = 7 WHERE k = 1"
    alter "old_$type" "DROP COLUMN \`a.c\`, DROP COLUMN a"
    echo "  the way out"
    alter "old_$type" "ADD COLUMN d String"
    alter "old_$type" "UPDATE d = \`a.d\` WHERE 1"
    alter "old_$type" "DROP COLUMN \`a.c\`, DROP COLUMN \`a.d\`"
    alter "old_$type" "RENAME COLUMN a TO y"

    # The part does not store `a` and `m.b`, so the mutation finds only the longer names there.
    echo "$type: the part has only the structure"
    create "late_$type" "a UInt64 ALIAS 1, \`a.b\` String, \`m.b\` UInt64 ALIAS 1, \`m.b.c\` String" "share_nested_offsets = 1"
    sql "INSERT INTO late_$type SELECT number, toString(number + 20), toString(number + 30) FROM numbers(2)"
    alter "late_$type" "MODIFY COLUMN a UInt64 DEFAULT 5, MODIFY COLUMN \`m.b\` UInt64 DEFAULT 6"
    alter "late_$type" "RENAME COLUMN a TO y"
    alter "late_$type" "DROP COLUMN a"
    alter "late_$type" "RENAME COLUMN \`m.b\` TO \`m.y\`"
    alter "late_$type" "DROP COLUMN \`m.b\`"

    echo "$type: an alias beside an array"
    create "alias_$type" "a UInt64 ALIAS 1, \`a.b\` Array(UInt64)" "share_nested_offsets = 1"
    sql "INSERT INTO alias_$type SELECT number, range(number + 1) FROM numbers(2)"
    alter "alias_$type" "MODIFY COLUMN a UInt64 DEFAULT 5"
    alter "alias_$type" "ADD COLUMN \`a.c\` Array(UInt64)"
    alter "alias_$type" "CLEAR COLUMN \`a.b\`"
    alter "alias_$type" "RENAME COLUMN \`a.b\` TO \`a.c\`"
    alter "alias_$type" "ADD COLUMN \`k.b\` Array(UInt64) ALIAS [k]"
    alter "alias_$type" "MODIFY COLUMN \`k.b\` Array(UInt64) DEFAULT [7]"

    echo "$type: a structure in a structure"
    create "deep_$type" "\`m.b.c\` String, \`m.b.d\` Array(UInt64), \`m.x\` UInt64" "share_nested_offsets = 1"
    sql "INSERT INTO deep_$type SELECT number, toString(number + 20), range(number + 1), number + 30 FROM numbers(2)"
    alter "deep_$type" "DROP COLUMN \`m.b\`"
    alter "deep_$type" "ADD COLUMN \`m.b.c\` String DEFAULT 'new'"

    echo "$type: independent names"
    create "independent_$type" "x UInt64, \`n.c\` Array(UInt64)" "share_nested_offsets = 0"
    sql "INSERT INTO independent_$type SELECT number, number + 10, range(number + 1) FROM numbers(2)"
    alter "independent_$type" "RENAME COLUMN x TO n"
    alter "independent_$type" "DROP COLUMN n"
done
