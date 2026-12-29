#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The backup of a view does not have the definition of its table. If the parts do not say how many rows a mark has, the table cannot know it,
# and with another number the queries would read wrong rows.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1 < /dev/null
}

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

sql "CREATE TABLE source (n UInt64) ENGINE = MergeTree ORDER BY n"
for bytes in 0 10485760; do
    echo "-- index_granularity_bytes = $bytes"
    sql "CREATE MATERIALIZED VIEW v ENGINE = SharedMergeTree('$path/v_$bytes', '1') ORDER BY n
        SETTINGS storage_policy = 's3_cache', index_granularity_bytes = $bytes, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0 AS SELECT n FROM source"
    sql "INSERT INTO source SELECT number FROM numbers(10)"
    sql "BACKUP TABLE v TO $(backup "$bytes")" | cut -f 2
    sql "DROP TABLE v SYNC"
    sql "RESTORE TABLE v FROM $(backup "$bytes")" | grep -oE "RESTORED|does not fit the granularity of the table|\([A-Z_]+\)$" | paste -sd ' '
    sql "DROP TABLE IF EXISTS w SYNC; RENAME TABLE v TO w; SELECT count(), sum(n) FROM w"
    sql "DROP TABLE w SYNC"
done
