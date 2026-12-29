#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: ON CLUSTER

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement with ON CLUSTER is executed again after many errors. If it was committed before the error, it must not be.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 1 --alter_sync 1 \
        --distributed_ddl_output_mode throw -q "$1" 2>&1 < /dev/null
}

function get_error()
{
    sql "$1" | grep -oE "so it is not executed again|maximum retries exceeded" | uniq
}

function disable_failpoints()
{
    for name in smt_on_cluster_fail_after_commit smt_commit_alter_zk_fail_after_op; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

function create()
{
    sql "CREATE TABLE $1 (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', replicated_max_mutations_in_one_entry = 1"
    sql "INSERT INTO $1 VALUES (1, 0)"
}

function count_mutations()
{
    sql "SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1'"
}

function kill_mutations()
{
    sql "KILL MUTATION WHERE database = currentDatabase() AND table = '$1' AND $2 SYNC FORMAT Null"
}

on_cluster="ON CLUSTER test_shard_localhost"

echo "-- an earlier mutation fails"
create earlier
sql "ALTER TABLE earlier UPDATE v = throwIf(1, 'the first one fails') WHERE 1 SETTINGS mutations_sync = 0"
get_error "ALTER TABLE earlier $on_cluster UPDATE v = v + 1 WHERE 1"
count_mutations earlier
kill_mutations earlier "mutation_id = '0000000000'"
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'earlier' AND NOT is_done") == 0 ]] && break
    sleep 0.1
done
sql "SELECT v FROM earlier"

echo "-- the own mutation fails"
create own
get_error "ALTER TABLE own $on_cluster UPDATE v = throwIf(1, 'it fails') WHERE 1"
count_mutations own
kill_mutations own 1

echo "-- the own mutation is killed"
create killed
sql "SYSTEM STOP MERGES killed"
get_error "ALTER TABLE killed $on_cluster UPDATE v = v + 1 WHERE 1" &
for _ in {1..600}; do
    [[ $(count_mutations killed) == *1 ]] && break
    sleep 0.1
done
kill_mutations killed 1
# If the statement was executed again, this lets it end, and the row shows it.
sql "SYSTEM START MERGES killed"
wait
count_mutations killed
sql "SELECT v FROM killed"

echo "-- Keeper does not answer to the commit of the mutation"
create reply
sql "SYSTEM ENABLE FAILPOINT smt_commit_alter_zk_fail_after_op"
sql "ALTER TABLE reply $on_cluster UPDATE v = v + 1 WHERE 1 FORMAT Null"
sql "SYSTEM DISABLE FAILPOINT smt_commit_alter_zk_fail_after_op"
count_mutations reply
sql "SELECT v FROM reply"

echo "-- an error after the commit"
create source
create target
sql "SYSTEM ENABLE FAILPOINT smt_on_cluster_fail_after_commit"
get_error "ALTER TABLE target $on_cluster ATTACH PARTITION ID 'all' FROM source"
get_error "ALTER TABLE target $on_cluster ADD COLUMN added UInt8"
sql "SYSTEM DISABLE FAILPOINT smt_on_cluster_fail_after_commit"
sql "SELECT count() FROM target"
sql "SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 'target' ORDER BY position"

echo "-- an error in a later command of the same statement"
create several
# The memory limit is reached while the second command is checked. The mutation is committed already then.
get_error "ALTER TABLE several $on_cluster UPDATE v = v + 1 WHERE 1, ADD COLUMN IF NOT EXISTS added UInt64 DEFAULT length(range(50000000))
    SETTINGS max_memory_usage = 100000000"
count_mutations several
sql "SELECT v FROM several"

echo "-- an error before the commit"
get_error "ALTER TABLE target $on_cluster DROP COLUMN missing"
sql "ALTER TABLE target $on_cluster DROP COLUMN added FORMAT Null"
sql "SELECT count() FROM target"
