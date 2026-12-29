#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SYSTEM RESTART REPLICA takes the inner table of a view out of the catalog for some time. A TRUNCATE of the view at this moment has to wait
# for it, or to fail. It must not be confirmed while the rows are still there.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1 < /dev/null
}
trap 'sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"' EXIT

function wait_for()
{
    local end=$((SECONDS + 60))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function count_inner()
{
    sql "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = '$inner'"
}

# Sets inner and restart. When this returns, the inner table is not in the catalog, and it comes back when the failpoint is disabled.
function create_and_restart()
{
    sql "CREATE MATERIALIZED VIEW $1 ENGINE = SharedMergeTree ORDER BY n SETTINGS storage_policy = 's3_cache' AS SELECT n FROM source"
    inner=".inner_id.$(sql "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'")"
    sql "INSERT INTO source SELECT number FROM numbers(10)"
    sql "SYSTEM ENABLE FAILPOINT restart_replica_fail_after_detach"
    sql "SYSTEM RESTART REPLICA \`$inner\`" | grep -oE "\([A-Z_]+\)$" &
    restart=$!
    wait_for "SELECT count() = 0 FROM system.tables WHERE database = currentDatabase() AND name = '$inner'"
}

sql "CREATE TABLE source (n UInt64) ENGINE = MergeTree ORDER BY n"

echo "-- the restart succeeds in the end"
create_and_restart v
query_id="$CLICKHOUSE_TEST_UNIQUE_NAME"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "TRUNCATE TABLE v" &
truncate=$!
while kill -0 "$truncate" 2> /dev/null && [[ $(sql "SELECT count() FROM system.processes WHERE query_id = '$query_id'") == 0 ]]; do
    sleep 0.1
done
count_inner
sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
wait "$truncate" "$restart"
count_inner
sql "SELECT count() FROM v"
sql "INSERT INTO source VALUES (1)"
sql "SELECT count() FROM v"

echo "-- the restart fails, so the table does not come back"
create_and_restart w
wait "$restart"
sql "TRUNCATE TABLE w" | grep -oE "\([A-Z_]+\)$" | tail -n 1
sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
sql "ATTACH TABLE \`$inner\`"
sql "SELECT count() FROM w"
sql "TRUNCATE TABLE w"
sql "SELECT count() FROM w"

echo "-- the view is dropped during the restart"
create_and_restart x
sql "DROP TABLE x SYNC" &
drop=$!
while kill -0 "$drop" 2> /dev/null && [[ $(sql "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'x'") == 1 ]]; do
    sleep 0.1
done
sql "SYSTEM DISABLE FAILPOINT restart_replica_fail_after_detach"
wait "$drop" "$restart"
count_inner
