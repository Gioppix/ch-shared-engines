#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: SYSTEM RECONNECT ZOOKEEPER
# long: with `old_parts_lifetime = 160`, a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query reads parts that a merge has removed. If the session of its replica ends meanwhile, the epoch goes on in the next session.
# The position still has to say that these parts are used, otherwise a cleaner deletes their objects under the query.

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

# In the first moments after the end of a session, each statement can fail.
function repeat()
{
    local output
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        output=$(sql "$1") && return
        sleep 0.1
    done
    echo "timeout: $output"
}

function get_epoch()
{
    sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'"
}

function get_last_entry()
{
    sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/log'"
}

# The entries that r1 names as used, as soon as it has published the entry $1.
function show_in_use()
{
    wait_for "SELECT toInt64(extract(value, 'applied: ([0-9-]*)')) >= $1 FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'"
    sql "SELECT arrayMap(entry -> entry = '$merge' ? 'the merge' : entry, extractAll(value, 'in use: ([0-9]*)'))
        FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'"
}

for i in 1 2; do
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = 160"
done
epoch=$(get_epoch)
sql "INSERT INTO r1 SELECT number FROM numbers(100)"
sql "INSERT INTO r1 SELECT number + 100 FROM numbers(100)"
sql "SYSTEM SYNC REPLICA r2"

# Reads one part after the other, and does not end before it is killed.
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-reader" --max_threads 1 --max_block_size 1 --function_sleep_max_microseconds_per_block 0 \
    -q "SELECT sum(k) FROM r1 WHERE sleepEachRow(3) = 0 FORMAT Null" > /dev/null 2>&1 &
wait_for "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-reader' AND read_rows > 0"

sql "OPTIMIZE TABLE r2 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM SYNC REPLICA r1"
merge=$(get_last_entry)
echo "-- in the session in which the query has begun"
show_in_use "$merge"

owner=$(sql "SELECT ephemeralOwner FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'active'")
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'active' AND ephemeralOwner != $owner"
# With a new entry, the position has to be written again.
repeat "INSERT INTO r2 SELECT number + 200 FROM numbers(100)"
repeat "SYSTEM SYNC REPLICA r1"
last=$(get_last_entry)
echo "-- in the next one"
show_in_use "$last"
sql "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-reader'"
[[ $(get_epoch) == "$epoch" ]] || echo "another epoch"

sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-reader' SYNC FORMAT Null"
wait
echo "-- the query has ended"
wait_for "SELECT value NOT LIKE '%in use%' FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'"
sql "SELECT count(), sum(k) FROM r1"
