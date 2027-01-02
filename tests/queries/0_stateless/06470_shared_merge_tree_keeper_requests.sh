#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# How many requests to Keeper an insert costs with two replicas: one looks for its deduplication hash, one is for the block number, and one
# for the commit. Each replica reads the new entry of the log once, and the same request sets a watch on the entry after it.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
inserts=10
start=$(date +%s)

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1"
}

function count_requests()
{
    sql "SYSTEM FLUSH LOGS zookeeper_log"
    # The items of a multi request have the same xid. A replica also writes its position and looks at its epoch from time to time.
    sql "SELECT uniqExact(session_id, xid) FROM system.zookeeper_log
        WHERE event_time >= toDateTime($start) AND type = 'Request' AND startsWith(path, '$path/')
            AND match(substring(path, length('$path') + 1), '^/(log|parts|block_numbers|deduplication_hashes)')"
}

for replica in 1 2; do
    sql "CREATE TABLE t$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
# The first insert into a partition creates more nodes.
sql "INSERT INTO t1 VALUES (0)"
sql "SYSTEM SYNC REPLICA t2"

before=$(count_requests)
for ((k = 1; k <= inserts; ++k)); do
    sql "INSERT INTO t1 VALUES ($k)"
    # A query does not send requests. Without waiting, the other replica would read several entries at once.
    end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "SELECT count() FROM t2") == $((k + 1)) ]] && break
        sleep 0.1
    done
done
after=$(count_requests)

sql "SELECT count() FROM t2"
requests=$((after - before))
((requests >= 5 * (inserts - 1) && requests < 6 * inserts)) && echo "5 requests" || echo "$requests requests for $inserts inserts"
