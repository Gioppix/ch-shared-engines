#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER
# no-replicated-database: creates its own database with this engine

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica that executes the TRUNCATE of a `Replicated` database loses its session in Keeper. From then on another replica of the shard can
# execute the entry and finish it, and new rows can be inserted. So the first replica must not go on in its next session.

db="${CLICKHOUSE_DATABASE}_replicated"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --select_sequential_consistency 1 --database_replicated_allow_replicated_engine_arguments 3 -q "$1" 2>&1
}

function show()
{
    sql "SELECT p, arraySort(groupArray(k)) FROM $db.t GROUP BY p ORDER BY p"
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit" > /dev/null' EXIT

sql "CREATE DATABASE $db ENGINE = Replicated('/test/$CLICKHOUSE_DATABASE/db', 's1', 'r1')"
sql "CREATE TABLE $db.t (p UInt8, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/{shard}/t', '{replica}')
    PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO $db.t VALUES (1, 1), (2, 2), (3, 3)"

sql "SYSTEM ENABLE FAILPOINT smt_drop_partition_pause_before_commit"
(sql "TRUNCATE TABLE $db.t" | grep -q "Exception" && echo "refused") &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_drop_partition_pause_before_commit PAUSE" || echo "timeout"
entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '/test/$CLICKHOUSE_DATABASE/db/log'")
sql "SYSTEM RECONNECT ZOOKEEPER"
# Keeper can need the whole timeout of the last session until it deletes its nodes. Before that, no other replica can execute the entry, so
# this one would go on.
end=$((SECONDS + 120))
until [[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '/test/$CLICKHOUSE_DATABASE/db/log/$entry/active'") == 0 ]]; do
    ((SECONDS < end)) || { echo "timeout: the last session has not ended"; break; }
    sleep 0.1
done
for _ in {1..300}; do
    # Without a session it is refused. It is the same block each time, so it is added once.
    [[ -z $(sql "INSERT INTO $db.t VALUES (1, 11), (2, 12), (3, 13)") ]] && break
    sleep 0.2
done
sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit"
wait
show

echo "-- in one session"
for _ in {1..300}; do
    [[ -z $(sql "TRUNCATE TABLE $db.t") ]] && break
    sleep 0.2
done
show
sql "INSERT INTO $db.t VALUES (1, 21)"
show
