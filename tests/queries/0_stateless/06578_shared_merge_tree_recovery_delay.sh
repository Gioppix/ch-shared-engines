#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"' EXIT

# If the object storage does not get the log of a table with recovery, inserts go on. So an operator has to see it.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k SETTINGS storage_policy = 's3_cache',
        shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_recovery_period_seconds = $2"
}

delay_of="FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table"

create without 0
create with 1
sql "INSERT INTO without VALUES (1)"
sql "SELECT 'without recovery', recovery_delay $delay_of = 'without'"

sql "INSERT INTO with VALUES (1)"
wait_for "SELECT recovery_delay = 0 $delay_of = 'with'"

sql "SYSTEM ENABLE FAILPOINT smt_recovery_throw_before_position"
sql "INSERT INTO with VALUES (2)"
wait_for "SELECT recovery_delay >= 5 $delay_of = 'with'"
wait_for "SYSTEM RELOAD ASYNCHRONOUS METRICS; SELECT value >= 5 FROM system.asynchronous_metrics WHERE metric = 'SharedMergeTreeMaxRecoveryDelay'"
# The first entry counts, not the last one.
sql "INSERT INTO with VALUES (3)"
sql "SELECT 'the object storage refuses', recovery_delay >= 5 $delay_of = 'with'"

sql "SYSTEM DISABLE FAILPOINT smt_recovery_throw_before_position"
wait_for "SELECT recovery_delay = 0 $delay_of = 'with'"
sql "SELECT 'it answers again', count() FROM with"
