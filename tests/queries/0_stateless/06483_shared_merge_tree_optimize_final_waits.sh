#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `OPTIMIZE ... FINAL` of a `SharedMergeTree` waits for the merges of others. It merges the parts that were there when it began, so
# newer parts do not hold it up.
# The tables are not dropped at the end: the merge gate checks them after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
start=$($CLICKHOUSE_CLIENT -q "SELECT now()")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"' EXIT

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

table=r

# Runs OPTIMIZE of the partition $2 on the replica $1 with the options $3 in the background. Its output goes to the file $4.
function optimize()
{
    $CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-$4" --optimize_throw_if_noop 1 --optimize_skip_merged_partitions 0 \
        -q "OPTIMIZE TABLE $table$1 PARTITION $2 $3" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-$4" 2>&1 &
}

# The query $1 has looked at the partition and waits for others.
function wait_until_it_waits()
{
    wait_for "SYSTEM FLUSH LOGS text_log; SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= '$start'
        AND query_id = '$CLICKHOUSE_DATABASE-$1' AND message LIKE 'OPTIMIZE FINAL waits in the partition%'"
}

function show()
{
    sql "SYSTEM SYNC REPLICA ${table}1"
    # `system.parts` has the part of another replica only when it is open. A query that reads the data waits for that.
    sql "SELECT * FROM ${table}1 FORMAT Null"
    sql "SELECT name, rows FROM system.parts WHERE database = currentDatabase() AND table = '${table}1' AND active AND partition = '$1' ORDER BY name"
    sql "SELECT 'merges', count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: merge%' AND value LIKE '%remove: $1\\_%'"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

# The first replica merges the partition $1, and the second one runs OPTIMIZE FINAL $2 in the meantime. A new part arrives too.
function run_both()
{
    sql "INSERT INTO r1 SELECT $1, number FROM numbers(10)"
    sql "INSERT INTO r1 SELECT $1, number FROM numbers(5, 10)"
    sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
    optimize 1 "$1" FINAL "first$1"
    sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
    optimize 2 "$1" "FINAL $2" "second$1"
    wait_until_it_waits "second$1"
    sql "INSERT INTO r1 SELECT $1, number FROM numbers(100, 10)"
    sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
    wait
    cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-first$1" "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-second$1"
    show "$1"
}

echo "-- both replicas run the same query: one merge is enough, and the new part is left alone"
run_both 1 ""

echo "-- the log does not say whether the other merge has removed duplicates, so there is another one"
run_both 2 DEDUPLICATE

echo "-- only the query limits the time that it waits"
sql "INSERT INTO r1 SELECT 3, number FROM numbers(10)"
sql "INSERT INTO r1 SELECT 3, number FROM numbers(5, 10)"
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
optimize 1 3 FINAL first3
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
sql "OPTIMIZE TABLE r2 PARTITION 3 FINAL SETTINGS max_execution_time = 3" | grep -o -m1 'TIMEOUT_EXCEEDED\|QUERY_WAS_CANCELLED' | sed 's/.*/stopped/'
optimize 2 3 FINAL second3
wait_until_it_waits second3
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-second3' SYNC FORMAT Null"
sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
wait
cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-first3"
grep -o -m1 'QUERY_WAS_CANCELLED' "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-second3"
show 3

echo "-- with a TTL there is another merge only if the other one has left expired rows"
table=e
path="/clickhouse/tables/$CLICKHOUSE_DATABASE/e"
for i in 1 2; do
    sql "CREATE TABLE e$i (p UInt8, k UInt64, t DateTime) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k TTL t
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
# Its merge leaves them, like one that has begun before they expired.
sql "SYSTEM STOP TTL MERGES e1"
for partition in 4 5; do
    expires='2000-01-01 00:00:00'
    [[ $partition == 5 ]] && expires='2100-01-01 00:00:00'
    sql "INSERT INTO e1 SELECT $partition, number, '2100-01-01 00:00:00' FROM numbers(10)"
    sql "INSERT INTO e1 SELECT $partition, number, '$expires' FROM numbers(5, 10)"
    sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
    optimize 1 $partition FINAL first$partition
    sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
    optimize 2 $partition FINAL second$partition
    wait_until_it_waits second$partition
    sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
    wait
    cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-first$partition" "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-second$partition"
    show $partition
done

rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-first"* "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-second"*
