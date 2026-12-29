#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Somebody has removed the nodes of one table, and the root with all other tables is still there. The servers keep running.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function restore()
{
    local output
    output=$(sql "SYSTEM RESTORE REPLICA $1")
    grep -o -m1 "$2" <<< "$output" || echo "no '$2' in: $output"
}

function attach_again()
{
    sql "DETACH TABLE $1"
    sql "ATTACH TABLE $1"
}

function show()
{
    sql "SELECT count(), sum(k) FROM $1"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000"
done
sql "INSERT INTO r1 SELECT number % 2, number FROM numbers(100)"
# The clone refers to the objects of the part in the same root.
sql "ALTER TABLE r1 DETACH PARTITION 1"
show r2

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path'"
for i in 1 2; do
    for _ in {1..600}; do
        [[ $(sql "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r$i'") == 1 ]] && break
        sleep 0.1
    done
done

echo "-- nothing is recovered by a server that could not join the table afterwards"
restore r1 "this server still has the state from before. Nothing was recovered"
attach_again r1
restore r1 "only the nodes of the table are gone"
sql "SYSTEM RESTORE REPLICA r1 FORCE"
show r1

echo "-- the other one has not been attached again"
restore r2 "was lost and recovered as"
# The table itself finds out a bit later than the statement.
for _ in {1..600}; do
    has_reason=$(sql "SELECT zookeeper_exception LIKE '%was lost and recovered as%' FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'")
    [[ $has_reason == 1 ]] && break
    sleep 0.1
done
echo "$has_reason"
attach_again r2
sql "SYSTEM RESTORE REPLICA r2"
show r2
sql "ALTER TABLE r2 ATTACH PARTITION 1"
sql "SYSTEM SYNC REPLICA r1"
show r1

echo "-- only the recovered table is registered"
sql "SELECT count() FROM system.zookeeper WHERE path = (SELECT value || '/tables' FROM system.server_settings WHERE name = 'shared_merge_tree_root_path') AND value LIKE '%\n%: $path\n%'"
