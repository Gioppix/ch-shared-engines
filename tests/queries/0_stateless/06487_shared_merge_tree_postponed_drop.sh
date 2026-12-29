#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoint
# long: waits for more than the timeout of a session

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"' EXIT

# A drop that has to see for some time whether another process uses the epoch does not keep the server from dropping other tables.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function keeper()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "$1"
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

sql "CREATE TABLE r1 (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "CREATE TABLE other (k UInt64) ENGINE = MergeTree ORDER BY k"
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'")
[[ $epoch =~ ^[0-9a-f]{32}$ ]] || exit 1

# The epoch stays open, and looks like the one of a server with another data directory. So nobody knows whether that server has ended.
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE r1"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
keeper "rm '$path/epochs/$epoch/active'"
record=$(sql "SELECT replaceRegexpOne(value, 'data directory: [0-9a-f]+', 'data directory: $epoch') FROM system.zookeeper WHERE path = '$path/epochs' AND name = '$epoch' FORMAT TSVRaw")
[[ $record == *"data directory: $epoch"* ]] || exit 1
keeper "set '$path/epochs/$epoch' '$record
'"

# The replica has not read its parts, so the size of the table is unknown, and a drop with a limit would be refused.
is_postponed="SELECT count() FROM system.dropped_tables WHERE database = currentDatabase() AND table = 'r1' AND table_dropped_time > now()"

echo "-- meanwhile the table can come back"
start=$(sql "SELECT now()")
sql "ATTACH TABLE r1"
sql "DROP TABLE r1 SYNC SETTINGS max_table_size_to_drop = 0" &
wait_for "$is_postponed"
sql "UNDROP TABLE r1"
wait
sql "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"

echo "-- the drop is repeated later"
sql "DROP TABLE r1 SYNC SETTINGS max_table_size_to_drop = 0" &
wait_for "$is_postponed"

echo "-- meanwhile another table is dropped"
sql "DROP TABLE other SYNC"
sql "SELECT table FROM system.dropped_tables WHERE database = currentDatabase()"
sql "SELECT name, position(value, '$epoch') > 0 FROM system.zookeeper WHERE path = '$path/members'"

echo "-- the statement ends when the table is dropped"
wait
sql "SELECT count() FROM system.dropped_tables WHERE database = currentDatabase()"
sql "SELECT count() FROM system.zookeeper WHERE path = '${path%/t}'"

echo "-- this was no error"
sql "SYSTEM FLUSH LOGS text_log"
sql "SELECT level, count() > 0 FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= '$start' AND logger_name = 'DatabaseCatalog' AND message LIKE '%' || currentDatabase() || '.r1 %'
        AND (message LIKE 'Cannot drop table %' OR message LIKE '% cannot be dropped yet%') GROUP BY level"
