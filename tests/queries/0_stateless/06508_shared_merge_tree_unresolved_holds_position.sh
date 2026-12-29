#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: with `old_parts_lifetime = 160`, a replica writes its position every 10 to 20 seconds

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op;
        SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome;
    "
}
trap disable_failpoints EXIT

# The log above the position at which an insert was sent is the only proof of its outcome. As long as the outcome is unknown, the
# replica must not say that it has applied more, because then a cleaner may remove these entries. It must not count the insert as
# finished either, because then a cleaner may delete the object of its part, although the insert may have been committed.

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

function get_last_entry()
{
    sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '$path/log'"
}

for i in 1 2; do
    # The cleaner must not remove entries of the log that the test looks at.
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1, old_parts_lifetime = 160"
done
epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'")
position="FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'"
sql "INSERT INTO r1 SELECT number FROM numbers(100)"
sql "INSERT INTO r1 SELECT number + 100 FROM numbers(100)"
sql "SYSTEM SYNC REPLICA r2"

# Reads one part after the other, and does not end before it is killed.
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-reader" --max_threads 1 --max_block_size 1 --function_sleep_max_microseconds_per_block 0 \
    -q "SELECT sum(k) FROM r1 WHERE sleepEachRow(3) = 0 FORMAT Null" > /dev/null 2>&1 &
wait_for "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-reader' AND read_rows > 0"

sent=$(get_last_entry)
sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
sql "INSERT INTO r1 VALUES (1000)" | grep -oE "\([A-Z_]{4,}\)" | tail -n 1

# The query on r1 still uses the sources of this merge, so r1 has to write its position after it has applied the entry.
sql "OPTIMIZE TABLE r2 SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM SYNC REPLICA r1"
merge=$(get_last_entry)
wait_for "SELECT extractAll(value, 'in use: ([0-9]*)') = ['$merge'] $position"
echo "-- the replica has applied the merge, and does not say so. The first two inserts are finished, the third one is not"
sql "SELECT $merge > $sent, extract(value, 'applied: ([0-9-]*)') = '$sent', extract(value, 'resolved: ([0-9]*)') $position"

echo "-- as soon as the outcome is known, it does"
sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
sql "KILL QUERY WHERE query_id = '$CLICKHOUSE_DATABASE-reader' SYNC FORMAT Null"
wait
wait_for "SELECT extract(value, 'applied: ([0-9-]*)') = '$merge' AND extract(value, 'resolved: ([0-9]*)') = '3' AND value NOT LIKE '%in use%' $position"
sql "SELECT count(), max(k) FROM r1"
