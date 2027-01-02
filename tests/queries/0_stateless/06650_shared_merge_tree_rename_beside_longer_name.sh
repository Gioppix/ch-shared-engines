#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column of the `Nested` structure `n` gets the name `n.x` beside `n.x.y`. That one belongs to `n`, not to a structure `n.x`, so both keep their
# values, while the `RENAME COLUMN` waits and after it, and also in a part that is older than the renamed column.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql() { $CLICKHOUSE_CLIENT --async_insert 0 --lock_acquire_timeout 10 -q "$1" 2>&1; }

function show()
{
    echo "  $1"
    sql "SELECT k, \`n.x\`, \`n.x.y\`, \`n.x.y.size0\`, \`n.s.t\`, \`n.s\` FROM $2 ORDER BY k FORMAT JSONCompactEachRow" | sed 's/^/    /'
}

for type in compact wide packed; do
    min_bytes_for_wide_part=0
    [[ $type == compact ]] && min_bytes_for_wide_part=1000000000
    min_bytes_for_full_part_storage=0
    [[ $type == packed ]] && min_bytes_for_full_part_storage=1000000000
    t="t_$type"
    echo "$type"
    sql "CREATE TABLE $t (k UInt64, \`n.x.y\` Array(String), \`n.s.t\` String) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$t', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', share_nested_offsets = 1, min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0,
            min_bytes_for_full_part_storage = $min_bytes_for_full_part_storage, min_rows_for_full_part_storage = 0"
    sql "SYSTEM STOP MERGES $t"
    # This part does not have the two columns that are renamed.
    sql "INSERT INTO $t VALUES (1, ['a', 'b'], 'old')"
    sql "ALTER TABLE $t ADD COLUMN \`n.b\` Array(UInt8), ADD COLUMN \`n.c\` UInt8 DEFAULT 7"
    sql "INSERT INTO $t (k, \`n.x.y\`, \`n.s.t\`, \`n.b\`, \`n.c\`) VALUES (2, ['p', 'q', 'r'], 'new', [3, 4, 5], 8)"
    sql "ALTER TABLE $t RENAME COLUMN \`n.b\` TO \`n.x\`, RENAME COLUMN \`n.c\` TO \`n.s\` SETTINGS alter_sync = 0, mutations_sync = 0"
    show "while it waits" "$t"
    sql "SYSTEM START MERGES $t"
    sql "ALTER TABLE $t DELETE WHERE 0 SETTINGS mutations_sync = 2"
    show "after it" "$t"
    sql "INSERT INTO $t (k, \`n.x.y\`, \`n.s.t\`, \`n.x\`, \`n.s\`) VALUES (3, ['z'], 'newest', [6], 9)"
    sql "OPTIMIZE TABLE $t FINAL"
    show "after a merge" "$t"
    # These could take the values of the longer names along.
    for command in "DROP COLUMN \`n.x\`" "RENAME COLUMN \`n.s\` TO \`n.c\`"; do
        echo "  $command: $(sql "ALTER TABLE $t $command" | grep -oE '\([A-Z_]{8,}\)' | tail -n 1)"
    done
done
