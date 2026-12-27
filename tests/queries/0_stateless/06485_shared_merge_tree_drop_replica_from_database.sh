#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM DROP REPLICA
# long: waits for more than the timeout of a session

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash;
        SYSTEM DISABLE FAILPOINT smt_drop_replica_pause_before_removal;
    "
}
trap disable_failpoints EXIT

# SYSTEM DROP REPLICA for a database: the tables are observed at the same time, so the statement waits only once.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
replicated_path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/replicated"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}

function epoch_of()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '2'"
}

function replicas()
{
    for t in a b; do
        sql "SELECT '$t', groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$path/$t/members' ORDER BY name)"
    done
    sql "SELECT 'replicated', groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$replicated_path/replicas' ORDER BY name)"
}

for t in a b; do
    for i in 1 2; do
        sql "CREATE TABLE $t$i (k UInt64) ENGINE = SharedMergeTree('$path/$t', '$i') ORDER BY k SETTINGS storage_policy = 's3_cache'"
    done
done
for i in 1 2; do
    sql "CREATE TABLE z$i (k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/replicated', '$i') ORDER BY k"
done
replicas

echo "-- the processes of the replicas 2 do not come back, and their epochs were not closed"
epoch_a=$(epoch_of a)
epoch_b=$(epoch_of b)
[[ $epoch_a =~ ^[0-9a-f]{32}$ && $epoch_b =~ ^[0-9a-f]{32}$ ]] || exit 1
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE a2"
sql "DETACH TABLE b2"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE z2 SYNC"
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/a/epochs/$epoch_a/active'; rm '$path/b/epochs/$epoch_b/active'"

echo "-- when the first table has waited for long enough, the other one has too. The table of another engine did not wait"
sql "SYSTEM ENABLE FAILPOINT smt_drop_replica_pause_before_removal"
query_id="${CLICKHOUSE_DATABASE}_drop"
output=$(mktemp "${CLICKHOUSE_TMP}/drop_replica.XXXXXX")
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "SYSTEM DROP REPLICA '2' FROM DATABASE $CLICKHOUSE_DATABASE" >"$output" 2>&1 &
sql "SYSTEM WAIT FAILPOINT smt_drop_replica_pause_before_removal PAUSE"
replicas
sql "SYSTEM FLUSH LOGS text_log"
sql "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
    AND query_id = '$query_id' AND message LIKE 'Will see for % ms whether anybody uses the epoch%'"

echo "-- each table is still checked on its own: b gives a sign of life"
# The same as a real sign of life. The client of Keeper does not parse an empty value.
sql "INSERT INTO system.zookeeper (path, name, value) VALUES ('$path/b/epochs/$epoch_b', 'alive', '')"
sql "SYSTEM NOTIFY FAILPOINT smt_drop_replica_pause_before_removal"
wait
sql "SYSTEM DISABLE FAILPOINT smt_drop_replica_pause_before_removal"
grep -o -m1 "(TABLE_WAS_NOT_DROPPED)" "$output" || cat "$output"
rm "$output"
replicas

sql "ATTACH TABLE a2"
sql "ATTACH TABLE b2"
sql "ATTACH TABLE z2"
for t in a b z; do
    sql "DROP TABLE ${t}2 SYNC"
    sql "DROP TABLE ${t}1 SYNC"
done
sql "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND position(value, '$path') > 0"
