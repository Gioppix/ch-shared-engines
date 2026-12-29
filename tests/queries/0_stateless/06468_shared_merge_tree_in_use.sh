#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, long
# no-fasttest: needs S3
# long: with `old_parts_lifetime = 160`, a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The objects of removed parts may be deleted when all replicas have applied the entry that has removed them, and none of them says
# in its position that it still uses them.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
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

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '$1'"
}

# Waits until the replica $1 has published the entry $2 and the list $3 of used entries.
function wait_for_position()
{
    wait_for "SELECT toInt64(extract(value, 'applied: ([0-9-]*)')) >= $2 AND extractAll(value, 'in use: ([0-9]*)') = $3
        FROM system.zookeeper WHERE path = '$path/epochs/$(get_epoch "$1")' AND name = 'position'"
}

function show_parts()
{
    # `system.parts` has the part of another replica only when it is open. A query that reads the data waits for that.
    for i in 1 2; do sql "SELECT count() FROM r$i WHERE NOT ignore(k) FORMAT Null"; done
    sql "SELECT table, active, count() FROM system.parts WHERE database = currentDatabase() GROUP BY table, active ORDER BY table, active"
}

for i in 1 2; do
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = 160"
done
sql "INSERT INTO r1 SELECT number FROM numbers(100)"
sql "INSERT INTO r1 SELECT number + 100 FROM numbers(100)"
sql "SYSTEM SYNC REPLICA r2"

# Reads one part after the other, and does not end before it is killed.
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-reader" --max_threads 1 --max_block_size 1 --function_sleep_max_microseconds_per_block 0 \
    -q "SELECT sum(k) FROM r1 WHERE sleepEachRow(3) = 0 FORMAT Null" > /dev/null 2>&1 &
wait_for "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-reader' AND read_rows > 0"

sql "OPTIMIZE TABLE r2 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM SYNC REPLICA r1"
merge=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/log'")

echo "-- a query on r1 reads the sources of the merge"
wait_for_position 1 "$merge" "['$merge']"
wait_for_position 2 "$merge" "[]"
show_parts

echo "-- the next merge has nothing to do with the query"
sql "INSERT INTO r2 SELECT number + 200 FROM numbers(100)"
sql "OPTIMIZE TABLE r2 SETTINGS optimize_throw_if_noop = 1"
last=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/log'")
sql "SYSTEM SYNC REPLICA r1"
wait_for_position 1 "$last" "['$merge']"
# Removed parts leave the memory when the position is written.
wait_for_position 2 "$last" "[]"
show_parts

echo "-- the query has ended"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-reader' SYNC FORMAT Null"
wait
wait_for_position 1 "$last" "[]"
show_parts
sql "SELECT count(), sum(k) FROM r1"
