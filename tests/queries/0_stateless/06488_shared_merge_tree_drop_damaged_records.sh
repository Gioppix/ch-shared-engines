#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# DROP TABLE of a table with records in Keeper that this server cannot read.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
}

echo "-- damaged records are removed, too"
create damaged
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/damaged/parts/all_1_1_0' 'x'; create '$path/damaged/deduplication_hashes/all_1' 'x'"
sql "DROP TABLE damaged SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'damaged'"
sql "SYSTEM FLUSH LOGS text_log"
sql "SELECT level, extract(message, 'It has .*') FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND message LIKE '%$path/damaged/parts/all_1_1_0 %'
    FORMAT TSVRaw"

echo "-- a newer server may have written the record, so somebody has to decide, and the statement does not wait for that"
create newer
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/newer/parts/all_1_1_0' 'format version: 2
'"
sql "DROP TABLE newer SYNC" | grep -o -m1 "(UNKNOWN_FORMAT_VERSION)"
sql "SELECT table FROM system.dropped_tables WHERE database = currentDatabase()"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/newer' AND name LIKE 'dropping-%'"

echo "-- the server goes on by itself afterwards"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/newer/parts/all_1_1_0'"
end=$((SECONDS + 120))
while [[ $(sql "SELECT count() FROM system.dropped_tables WHERE database = currentDatabase()") != 0 ]]; do
    ((SECONDS < end)) || { echo "timeout"; break; }
    sleep 0.5
done
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'newer'"
