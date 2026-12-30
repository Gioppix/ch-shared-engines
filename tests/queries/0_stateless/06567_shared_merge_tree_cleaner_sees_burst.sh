#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A cleaner that waits for one old entry looks rarely. When many new ones come, it has to look soon, otherwise the log would grow for minutes.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
start=$(date +%s)

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function clean_up()
{
    sql "SYSTEM DISABLE FAILPOINT smt_backup_pause_before_open"
    sql "SYSTEM DISABLE FAILPOINT smt_cleaner_many_entries_is_ten"
}
trap clean_up EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    until [[ $(sql "$1") == 1 ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.2
    done
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
        old_parts_lifetime = 0, cleanup_delay_period = 3, cleanup_delay_period_random_add = 0"
sql "INSERT INTO t VALUES (1)"
sql "INSERT INTO t VALUES (2)"

# The backup holds the parts that the merge removes.
sql "SYSTEM ENABLE FAILPOINT smt_backup_pause_before_open"
sql "BACKUP TABLE t TO Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME')" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log" &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_backup_pause_before_open PAUSE"
sql "OPTIMIZE TABLE t SETTINGS optimize_throw_if_noop = 1"

# The first look comes when the merge has waited for 30 seconds. Then the time doubles: after 6 and 12 seconds the next look is 24 seconds away.
wait_for "SYSTEM FLUSH LOGS zookeeper_log;
    WITH arrayDifference(arraySort(groupArray(toUnixTimestamp(event_time)))) AS gaps SELECT gaps[-2] BETWEEN 5 AND 9 AND gaps[-1] BETWEEN 10 AND 19
    FROM system.zookeeper_log WHERE event_time >= toDateTime($start) AND type = 'Request' AND op_num = 'Exists' AND path = '$path/retired'"

sql "SYSTEM ENABLE FAILPOINT smt_cleaner_many_entries_is_ten"
sql "INSERT INTO t SELECT number FROM numbers(120) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_threads = 1"
# The merge and the newest entry stay. An entry can go when the replica has written that it has passed it, which can take 20 seconds.
wait_for "SELECT count() <= 10 FROM system.zookeeper WHERE path = '$path/log'"

# The longest time without a look, from the 15th entry on until the first one is removed. It does not depend on how long the INSERT takes.
sql "SYSTEM FLUSH LOGS zookeeper_log"
sql "WITH
        (SELECT assumeNotNull(arraySort(groupArray(event_time))[15]) FROM system.zookeeper_log
            WHERE event_time >= toDateTime($start) AND type = 'Request' AND op_num = 'Create' AND path = '$path/log/log-') AS many_entries,
        (SELECT min(event_time) FROM system.zookeeper_log WHERE event_time > many_entries AND type = 'Request' AND op_num = 'Remove'
            AND startsWith(path, '$path/log/log-')) AS removed
    SELECT 'soon:', removed > many_entries AND many_entries >= toDateTime($start) AND arrayMax(arrayDifference(arraySort(arrayConcat(
        [toUnixTimestamp64Milli(assumeNotNull(many_entries))], groupArray(toUnixTimestamp64Milli(event_time)), [toUnixTimestamp64Milli(assumeNotNull(removed))])))) <= 10000
    FROM system.zookeeper_log WHERE event_time BETWEEN many_entries AND removed AND type = 'Request' AND op_num = 'Exists' AND path = '$path/retired' FORMAT TSV"

sql "SYSTEM DISABLE FAILPOINT smt_backup_pause_before_open"
wait
cut -f2 "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
sql "SELECT count() FROM t"
