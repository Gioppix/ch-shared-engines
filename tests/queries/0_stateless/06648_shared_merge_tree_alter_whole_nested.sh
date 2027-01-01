#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: waits for the mutation of each `ALTER`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `DROP COLUMN n` and `CLEAR COLUMN n` for a whole `Nested` structure must reach all its columns in all parts, or be refused.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql() { $CLICKHOUSE_CLIENT --async_insert 0 --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1; }

function create()
{
    sql "CREATE TABLE $1 (k UInt64, $2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_wide_part = $wide, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = $full,
            share_nested_offsets = 1"
}

# Prints the error of the statement, if it has one, and the rows after it.
function alter()
{
    local answer
    answer=$(sql "ALTER TABLE $1 $2")
    echo "  $2: $(grep -oE '\([A-Z_]{8,}\)' <<< "${answer:-(NO_ERROR)}" | tail -n 1)"
    grep -oE 'one by one: [^(]*[a-z`]' <<< "$answer" | head -n 1 | sed 's/^/    /'
    sql "SELECT * FROM $1 ORDER BY k FORMAT JSONCompactEachRow" | sed 's/^/    /'
}

for type in compact packed full; do
    wide=0
    full=0
    [[ $type == compact ]] && wide=1000000000
    [[ $type == packed ]] && full=1000000000

    create "t_$type" "\`n.x\` Array(UInt64), \`n.y\` Array(String), z UInt64, \`n.w\` Array(UInt64), \`m.b.c\` String, \`m.b.d\` String, \`m.e\` String"
    sql "INSERT INTO t_$type SELECT number, [number], ['y'], 5, [number + 7], 'c', 'd', 'e' FROM numbers(2)"
    echo "$type: $(sql "SELECT part_type, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_$type' AND active")"

    alter "t_$type" "CLEAR COLUMN n"
    alter "t_$type" "CLEAR COLUMN IF EXISTS n"
    alter "t_$type" "CLEAR COLUMN n IN PARTITION tuple()"
    alter "t_$type" "CLEAR COLUMN \`m.b\`"
    alter "t_$type" "CLEAR COLUMN IF EXISTS q"
    alter "t_$type" "CLEAR COLUMN \`m.b.c\`"
    alter "t_$type" "CLEAR COLUMN n.y"
    alter "t_$type" "DROP COLUMN n"
    alter "t_$type" "DROP COLUMN IF EXISTS n"
    alter "t_$type" "DROP COLUMN \`m.b\`"
    alter "t_$type" "DROP COLUMN n.w"
    alter "t_$type" "DROP COLUMN n"

    create "apart_$type" "\`m.b.c\` String, z UInt64, \`m.b.d\` String"
    sql "INSERT INTO apart_$type SELECT number, 'c', 5, 'd' FROM numbers(2)"
    alter "apart_$type" "DROP COLUMN \`m.b\`"
    alter "apart_$type" "DROP COLUMN m"

    # The first column of the structure has no values in the parts.
    create "alias_$type" "\`n.a\` Array(UInt64) ALIAS [1], \`n.x\` Array(UInt64), z UInt64"
    sql "INSERT INTO alias_$type SELECT number, [number + 50], 1 FROM numbers(2)"
    alter "alias_$type" "DROP COLUMN n"
    alter "alias_$type" "DROP COLUMN n.a"
    alter "alias_$type" "ADD COLUMN n.b UInt8 ALIAS 1 AFTER k, DROP COLUMN n"
    alter "alias_$type" "DROP COLUMN n"
    alter "alias_$type" "ADD COLUMN n.x Array(UInt64)"
    alter "alias_$type" "UPDATE z = 2 WHERE 1"
    create "ephemeral_$type" "\`n.a\` Array(UInt64) EPHEMERAL, \`n.x\` Array(UInt64), z UInt64"
    sql "INSERT INTO ephemeral_$type (k, n.x, z) SELECT number, [number + 50], 1 FROM numbers(2)"
    alter "ephemeral_$type" "DROP COLUMN n"
done
