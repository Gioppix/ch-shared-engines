#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A disk that is slow when the directories of old parts are deleted must not hold back the log. Every query that waits for a new entry
# would wait for the disk too, and so would the statements on other replicas that wait for the position of this one.
# The table is not dropped at the end: the merge gate compares it with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT smt_remove_parts_pause"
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

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
        cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, old_parts_lifetime = 160"
sql "INSERT INTO t SELECT number FROM numbers(10)"
sql "INSERT INTO t SELECT number + 10 FROM numbers(10)"
sql "SYSTEM ENABLE FAILPOINT smt_remove_parts_pause"
sql "OPTIMIZE TABLE t SETTINGS optimize_throw_if_noop = 1"
sql "SYSTEM WAIT FAILPOINT smt_remove_parts_pause PAUSE"

echo "-- a query reads the next entry"
sql "INSERT INTO t SELECT number + 20 FROM numbers(10)"
sql "SELECT count(), sum(k) FROM t SETTINGS max_execution_time = 10" | grep -oE '^[0-9].*|TIMEOUT_EXCEEDED' | tail -n 1

echo "-- the position goes on, and it says that the old parts are not removed yet"
last=$(sql "SELECT toUInt64(substring(max(name), 5)) FROM system.zookeeper WHERE path = '/clickhouse/tables/$CLICKHOUSE_DATABASE/t/log'")
wait_for "SELECT applied = $last AND entries_in_use = 1 FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 't'"

echo "-- until they are"
sql "SYSTEM DISABLE FAILPOINT smt_remove_parts_pause"
wait_for "SELECT applied = $last AND entries_in_use = 0 FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 't'"
sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND NOT active"
sql "SELECT count(), sum(k) FROM t"
