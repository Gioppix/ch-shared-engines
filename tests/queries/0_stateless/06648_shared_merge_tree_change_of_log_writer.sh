#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One of the replicas writes the log of the table to the object storage. After 20 times another one takes over, otherwise one server would do this work
# for all tables that it has created, as long as it lives.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

# How many deltas there were so far.
function get_version()
{
    sql "SELECT version FROM system.zookeeper WHERE path = '$path' AND name = 'recovery'"
}

for replica in 1 2 3; do
    sql "CREATE TABLE t_$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1"
done

begin=$(sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$path' AND name = 'recovery'")
last=$(($(get_version) + 42))
inserts=0
# No statement waits for a delta here, so the replicas decide who writes it.
while (($(get_version) < last && SECONDS < 300)); do
    sql "INSERT INTO t_1 VALUES ($((inserts++)))"
done
(($(get_version) >= last)) || echo "timeout at the version $(get_version) instead of $last"

sql "SYSTEM FLUSH LOGS text_log"
sql "SELECT uniqExact(extract(logger_name, '[.]t_([123]) ')) > 1 FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND logger_name LIKE '%' || currentDatabase() || '.t_%(SharedMergeTreeRecovery)'
        AND message LIKE 'The object storage has the log up to the entry %' AND toUInt64OrZero(extract(message, 'entry ([0-9]+)')) > $begin"
for replica in 1 2 3; do
    sql "SYSTEM SYNC REPLICA t_$replica"
    sql "SELECT count() = $inserts FROM t_$replica"
done
