#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Expired rows are removed by merges in the background. If a merge leaves no rows, there is no new part.
# The tables are not dropped at the end: the merge gate checks after the test that no empty part has left objects behind.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
start=$($CLICKHOUSE_CLIENT -q "SELECT now()")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_merge_resolve_fail smt_commit_merge_mutate_zk_fail_after_op smt_merge_lose_rows; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Two replicas of the table $1 with the TTL $2 and the settings $3. Merges begin only when the test starts them.
function create()
{
    for i in 1 2; do
        sql "CREATE TABLE $1$i (p UInt8, k UInt64, t DateTime) ENGINE = SharedMergeTree('$path/$1', '$i') PARTITION BY p ORDER BY k TTL $2
            SETTINGS storage_policy = 's3_cache', merge_with_ttl_timeout = 0, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000$3; SYSTEM STOP MERGES $1$i"
    done
}

# The entries of merges: the partition, how many parts they remove and how many they add.
function show_merges()
{
    sql "SELECT 'merge', extract(value, 'remove: (\\\\d+)_') AS p, countSubstrings(value, '\nremove: '), countSubstrings(value, '\nadd: ')
        FROM system.zookeeper WHERE path = '$path/$1/log' AND value LIKE '%type: merge%' ORDER BY p, name"
}

function show_rows()
{
    for i in 1 2; do
        sql "SELECT '$1$i', p, count(), sum(k) FROM $1$i GROUP BY p ORDER BY p SETTINGS select_sequential_consistency = 1"
    done
}

echo "-- all rows of the partition 1 are expired, so its merge reads and writes nothing"
create drop "t + INTERVAL 1 DAY"
sql "INSERT INTO drop1 SELECT 1, number, now() - INTERVAL 2 DAY FROM numbers(10)"
sql "INSERT INTO drop1 SELECT 1, number, now() - INTERVAL 2 DAY FROM numbers(10, 10)"
sql "INSERT INTO drop1 SELECT 2, number, now() FROM numbers(10)"
sql "SYSTEM START MERGES drop1"
wait_for "SELECT count() = 0 FROM drop1 WHERE p = 1"
show_rows drop
show_merges drop
sql "SYSTEM FLUSH LOGS part_log"
sql "SELECT merge_reason, rows, read_rows, ProfileEvents['S3PutObject'] + ProfileEvents['S3GetObject'] FROM system.part_log
    WHERE database = currentDatabase() AND table = 'drop1' AND event_type = 'MergeParts' AND error = 0"

echo "-- a merge can span the hole"
sql "SYSTEM STOP MERGES drop1"
sql "INSERT INTO drop1 SELECT 1, number, now() FROM numbers(3)"
sql "INSERT INTO drop1 SELECT 1, number, now() FROM numbers(3, 3)"
sql "SYSTEM START MERGES drop1; OPTIMIZE TABLE drop1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
show_rows drop
sql "CHECK TABLE drop2 SETTINGS check_query_single_value_result = 1"

echo "-- a merge removes some rows"
create some "t + INTERVAL 1 DAY"
sql "INSERT INTO some1 SELECT 1, number, if(number % 2, now(), now() - INTERVAL 2 DAY) FROM numbers(10)"
sql "SYSTEM START MERGES some1"
wait_for "SELECT count() = 5 FROM some1"
show_rows some
show_merges some

echo "-- rows expire while nothing else happens in the table"
create later "t + INTERVAL 5 SECOND"
sql "INSERT INTO later1 SELECT 1, number, now() FROM numbers(10)"
sql "SYSTEM START MERGES later1"
wait_for "SELECT count() = 0 FROM later1"
show_merges later

echo "-- a merge that has to read finds out that no row is left. The reply to its commit is lost, and its query is killed. Its objects are deleted later"
create where "t DELETE WHERE k < 100" ", shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO where1 SELECT 1, number, now() - INTERVAL 2 DAY FROM numbers(10)"
sql "INSERT INTO where1 SELECT 1, number, now() - INTERVAL 2 DAY FROM numbers(10, 10)"
sql "SYSTEM START MERGES where1"
sql "SYSTEM ENABLE FAILPOINT smt_merge_resolve_fail"
sql "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
sql "OPTIMIZE TABLE where1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1, max_execution_time = 10" | grep -o -m1 'UNKNOWN_STATUS_OF_TRANSACTION'
sql "SYSTEM DISABLE FAILPOINT smt_merge_resolve_fail"
wait_for "SELECT count() = 0 FROM where1"
show_rows where
show_merges where
wait_for "SYSTEM FLUSH LOGS text_log; SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= '$start'
    AND position(logger_name, '$CLICKHOUSE_DATABASE.where1') > 0 AND message LIKE 'The commit of the part % had succeeded%'"

echo "-- a merge without a reason to remove rows is not committed if they are missing"
sql "CREATE TABLE plain (k UInt64) ENGINE = SharedMergeTree('$path/plain', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO plain SELECT number FROM numbers(10)"
sql "INSERT INTO plain SELECT number FROM numbers(10, 10)"
sql "SYSTEM ENABLE FAILPOINT smt_merge_lose_rows"
sql "OPTIMIZE TABLE plain PARTITION tuple() SETTINGS optimize_throw_if_noop = 1" | grep -o -m1 'has made 0 rows of 20 rows'
sql "SYSTEM DISABLE FAILPOINT smt_merge_lose_rows"
sql "SELECT count(), uniqExact(_part) FROM plain"
show_merges plain
