#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"' EXIT

# A table with recovery replaces the deltas of its log by a new state from time to time. With the failpoint, after each delta.

root="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_position()
{
    sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$root' AND name = 'recovery'"
}

function count_objects()
{
    sql "SELECT count() FROM s3('$directory/$1', 'clickhouse', 'clickhouse', 'One')"
}

# Until the newest state is the one at the end of the log, and everything before the state before it is gone. $1: whether that one can be a base, 0 or 1 or both.
function wait_for_base()
{
    local position last objects
    for _ in {1..600}; do
        position=$(get_position)
        last=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$root/log'")
        objects=$(sql "
            WITH objects AS (SELECT splitByChar('-', _file)[1] AS kind, toInt64(splitByChar('-', _file)[3]) AS position
                    FROM s3('$directory/{first,base,segment,delta}-*', 'clickhouse', 'clickhouse', 'One')),
                (SELECT arrayReverseSort(groupUniqArrayIf(position, kind IN ('first', 'base'))) FROM objects) AS states
            SELECT states[1] = $position, length(states), min(position) = states[2], countIf(kind = 'first') = 0,
                countIf(kind = 'segment' AND position = states[1]) > 0, countIf(kind = 'delta' AND position = states[2]) > 0
            FROM objects FORMAT CSV")
        [[ $position == "$last" && $objects == "1,2,1,"[$1]",1,1" ]] && return
        sleep 0.1
    done
    echo "timeout: position $position, last entry $last, objects $objects"
}

function check_data()
{
    for i in 1 2; do
        sql "SYSTEM SYNC REPLICA t_$i"
        sql "SELECT is_readonly, (SELECT count() FROM t_$i), (SELECT sum(k) FROM t_$i)
            FROM system.replicas WHERE database = currentDatabase() AND table = 't_$i'"
    done
}

for i in 1 2; do
    sql "CREATE TABLE t_$i (k UInt64) ENGINE = SharedMergeTree('$root', '$i') PARTITION BY k % 10 ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, shared_merge_tree_recovery_period_seconds = 1"
done
directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'), '/', extract(value, 'prefix: ([^\n]*)'), '/recovery/', name)
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$root' AND name LIKE 'table-%') FORMAT TSV")
directory=$(sed -E 's|([^:])/+|\1/|g' <<< "$directory")

echo "-- deltas only, because the table is small"
sql "INSERT INTO t_1 SELECT number FROM numbers(50)"
sql "INSERT INTO t_2 SELECT number + 100 FROM numbers(50)"
sql "ALTER TABLE t_1 DROP PARTITION 3"
[[ $(count_objects "delta-*") -gt 0 && $(count_objects "first-*") == 1 && $(count_objects "base-*") == 0 ]] || echo "unexpected objects"

echo "-- the first base"
sql "SYSTEM ENABLE FAILPOINT smt_recovery_write_base_always"
sql "INSERT INTO t_1 SELECT number + 200 FROM numbers(50)"
# The failpoint can already have given one before the insert.
wait_for_base 01
check_data

echo "-- the next one takes over parts from it, but not the ones that are gone"
sql "OPTIMIZE TABLE t_2 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"
sql "ALTER TABLE t_2 DROP PARTITION 2"
wait_for_base 1
check_data

echo "-- a replica starts from a base, and everybody goes on from there"
sql "DETACH TABLE t_1; ATTACH TABLE t_1"
check_data
sql "SYSTEM DISABLE FAILPOINT smt_recovery_write_base_always"
sql "INSERT INTO t_1 VALUES (1000)"
sql "ALTER TABLE t_1 DROP PARTITION 4"
[[ $(count_objects "delta-*") -gt 0 ]] || echo "no delta after the base"
sql "DETACH TABLE t_2; ATTACH TABLE t_2"
check_data
sql "SELECT count() FROM system.zookeeper WHERE path = '$root' AND name = 'replaced'"
