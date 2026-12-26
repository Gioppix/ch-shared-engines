#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A repeated insert waits once until the replica has applied the log, and not once for each partition.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1"
}

# An `INSERT SELECT` without an order has no deduplication by default.
values=$(for p in {1..30}; do echo -n "($p, 1)"; done)
sql "CREATE TABLE t (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO t VALUES $values"
sql "SYSTEM SYNC REPLICA t"

start=$(sql "SELECT now64(6)")
sql "INSERT INTO t VALUES $values"
end=$(sql "SELECT now64(6)")
sql "SELECT count() FROM t"

sql "SYSTEM FLUSH LOGS zookeeper_log"
# The items of a multi request have the same xid. The replica can also read the log for other reasons.
sql "SELECT uniqExact(session_id, xid) AS requests, if(requests BETWEEN 1 AND 9, 'one wait', toString(requests) || ' requests')
    FROM system.zookeeper_log
    WHERE event_date >= yesterday() AND event_time BETWEEN '$start' AND '$end'
        AND type = 'Request' AND startsWith(path, '$path/log')" | cut -f2
