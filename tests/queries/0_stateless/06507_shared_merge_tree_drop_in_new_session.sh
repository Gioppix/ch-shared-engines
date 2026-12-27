#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement waits for the log of a `SharedMergeTree` when the session with Keeper ends. The replica notices that while it reads the
# log, and it needs some time to join again. The statement has sent nothing yet, so it goes on in the next session.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
start=$($CLICKHOUSE_CLIENT -q "SELECT now()")

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --keeper_max_retries 1000 \
        --keeper_retry_max_backoff_ms 200 -q "$1" 2>&1
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT smt_updater_pause; SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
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

sql "CREATE TABLE r (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"
sql "INSERT INTO r VALUES (7, 1), (8, 2)"

sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "ALTER TABLE r DROP PARTITION 7" &
# As soon as it has its block number, it waits for the log.
wait_for "SELECT count() FROM system.zookeeper WHERE path = '$path/block_numbers/7'"
sql "SYSTEM ENABLE FAILPOINT smt_join_out_of_memory"
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'r'"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
wait_for "SYSTEM FLUSH LOGS text_log; SELECT count() > 0 FROM system.text_log WHERE event_date >= yesterday() AND event_time >= '$start'
    AND logger_name LIKE '$CLICKHOUSE_DATABASE.r (%(SharedMergeTreePartsUpdater)' AND message LIKE 'Cannot apply the log: %Session expired%'"
sql "SYSTEM DISABLE FAILPOINT smt_join_out_of_memory"
wait

sql "SELECT p, k FROM r"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: drop%'"

# The table stays, so that the audit finds the record of the object that was dropped.
