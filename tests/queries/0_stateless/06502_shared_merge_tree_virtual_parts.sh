#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function clean_up()
{
    sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
    sql "SYSTEM DISABLE FAILPOINT smt_merge_pause_before_commit"
    sql "DROP USER IF EXISTS $user"
}
trap clean_up EXIT

# The parts that a server knows but has not opened, and the merges of other replicas.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

# As the table r$1 sees them.
function show()
{
    sql "SELECT partition_id, name, rows, bytes_on_disk > 0, is_open, uid != '', job_type, job_replica, job_create_time > now() - INTERVAL 1 HOUR, job_result, exception
        FROM system.virtual_parts WHERE database = currentDatabase() AND table = 'r$1' ORDER BY partition_id, name"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

echo "-- parts that cannot be opened"
sql "SYSTEM ENABLE FAILPOINT smt_open_part_fail"
sql "INSERT INTO r1 SELECT 1, number FROM numbers(10)"
sql "INSERT INTO r1 SELECT 1, number FROM numbers(20)"
sql "INSERT INTO r1 SELECT 2, number FROM numbers(30)"
end=$((SECONDS + 60))
query="SELECT count() FROM system.virtual_parts WHERE database = '$CLICKHOUSE_DATABASE' AND table = 'r2' AND open_exception LIKE '%Injected%'"
while ((SECONDS < end)) && [[ $(sql "$query") != 3 ]]; do sleep 0.1; done
sql "$query"
show 2
sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'r2'"
sql "SYSTEM RELOAD ASYNCHRONOUS METRICS; SELECT value >= 3 FROM system.asynchronous_metrics WHERE metric = 'SharedMergeTreeMaxUnopenedParts'"

echo "-- the reason needs SELECT, the rows need SHOW TABLES"
sql "CREATE USER $user; GRANT SELECT ON system.virtual_parts TO $user"
query="SELECT count(), countIf(open_exception != '') FROM system.virtual_parts WHERE database = '$CLICKHOUSE_DATABASE' AND table = 'r2'"
$CLICKHOUSE_CLIENT --user "$user" -q "$query"
sql "GRANT SHOW TABLES ON $CLICKHOUSE_DATABASE.r2 TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "$query"
sql "GRANT SELECT ON $CLICKHOUSE_DATABASE.r2 TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "$query"

echo "-- open"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
sql "SELECT count() FROM r2 WHERE NOT ignore(k)"
show 2

echo "-- a merge of the other replica"
sql "SYSTEM ENABLE FAILPOINT smt_merge_pause_before_commit"
sql "OPTIMIZE TABLE r1 PARTITION 1 SETTINGS optimize_throw_if_noop = 1" &
sql "SYSTEM WAIT FAILPOINT smt_merge_pause_before_commit PAUSE"
show 2
sql "SYSTEM NOTIFY FAILPOINT smt_merge_pause_before_commit"
wait
sql "SYSTEM SYNC REPLICA r2"
sql "SELECT count() FROM r2 WHERE NOT ignore(k)"
show 2
