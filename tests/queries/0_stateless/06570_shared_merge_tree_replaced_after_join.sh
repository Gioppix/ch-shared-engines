#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: ends the session of the server

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When somebody recovers a table in another Keeper, `replaced` stops it here. A replica has to notice that at once, also if it has just joined the
# table or has a new session, and not only when it looks again.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function is_readonly()
{
    sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

function wait_for_readonly()
{
    local end=$((SECONDS + $3))
    until [[ $(is_readonly "$1") == "$2" ]]; do
        ((SECONDS < end)) || break
        sleep 0.2
    done
    is_readonly "$1"
}

# A replica looks writable until it has noticed that its session is gone. Only an answer of Keeper proves that it has a new one.
function sync()
{
    local output
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        output=$(sql "SYSTEM SYNC REPLICA $1") && return
        sleep 0.2
    done
    echo "timeout: $output"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$root/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 10000"
    wait_for_readonly "$1" 0 60
}

function replace()
{
    $CLICKHOUSE_KEEPER_CLIENT -q "create '$root/$1/replaced' 'format version: 1
generation: 1
'"
    # A second is enough, but not on a busy machine. Without the watch it takes up to 300.
    wait_for_readonly "$1" 1 100
    sql "INSERT INTO $1 VALUES (1)" | grep -o -m1 TABLE_IS_READ_ONLY
}

echo "-- after a CREATE"
create created
replace created

echo "-- after an ATTACH"
create attached
sql "DETACH TABLE attached"
sql "ATTACH TABLE attached"
wait_for_readonly attached 0 60
replace attached

echo "-- after a new session"
create connected
sql "SYSTEM RECONNECT ZOOKEEPER"
sync connected
wait_for_readonly connected 0 60
replace connected

# Nobody has recovered these tables. While `replaced` is there, a `DROP TABLE` leaves everything in Keeper and in the object storage to the other
# table, and here nobody would ever clean it.
for table in created attached connected; do
    $CLICKHOUSE_KEEPER_CLIENT -q "rm '$root/$table/replaced'"
done
sql "DROP TABLE created SYNC; DROP TABLE attached SYNC; DROP TABLE connected SYNC"
