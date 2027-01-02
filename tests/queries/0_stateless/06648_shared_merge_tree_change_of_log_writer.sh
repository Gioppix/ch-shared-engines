#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One of the replicas writes the log of the table to the object storage. After 20 times another one can take over, otherwise one server would do this
# work for all tables that it has created, as long as it lives.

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

# The deltas that another replica than the first one has written since the position $1.
function count_deltas_of_others()
{
    sql "SYSTEM FLUSH LOGS text_log"
    sql "SELECT count() FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE AND logger_name LIKE '%' || currentDatabase() || '.t_%(SharedMergeTreeRecovery)'
            AND match(logger_name, '[.]t_[23] ')
            AND message LIKE 'The object storage has the log up to the entry %' AND toUInt64OrZero(extract(message, 'entry ([0-9]+)')) > $1"
}

for replica in 1 2 3; do
    sql "CREATE TABLE t_$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') PARTITION BY k % 10 ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 3"
done
begin=$(sql "SELECT extract(value, 'position: ([0-9]+)') FROM system.zookeeper WHERE path = '$path' AND name = 'recovery'")

number=0
result="the writer has not changed"
# Each round changes the writer in half of the cases.
while ((SECONDS < 300)); do
    # Such a statement writes a delta itself, so there are 20 of them soon.
    while sql "INSERT INTO t_1 VALUES (9)" && sql "ALTER TABLE t_1 DROP PARTITION 9" && (($(get_version) % 20 != 0)); do :; done
    # No statement waits for a delta here, so the replicas decide who writes it.
    end=$((SECONDS + 5))
    while ((SECONDS < end)); do
        sql "INSERT INTO t_1 VALUES ($((number++ * 10)))"
    done
    if (($(count_deltas_of_others "$begin") > 0)); then
        result="the writer has changed"
        break
    fi
done
echo "$result"

for replica in 1 2 3; do
    sql "SYSTEM SYNC REPLICA t_$replica"
    sql "SELECT count() = $number FROM t_$replica"
done
