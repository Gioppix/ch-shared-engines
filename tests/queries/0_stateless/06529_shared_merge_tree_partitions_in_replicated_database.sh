#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, no-replicated-database, long
# no-fasttest: needs S3
# no-parallel: failpoints
# no-replicated-database: creates its own databases with this engine
# long: a replica writes its position every 10 to 20 seconds

# Otherwise the output of a statement has log lines of the server, which can name other errors than the one it ends with.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Replicated` database with several shards executes `TRUNCATE` and `MOVE PARTITION` once in each shard. The commit of the table also
# finishes the entry of the database. Otherwise, if a server died between the two, another replica would execute the statement again.

db_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"
db="${CLICKHOUSE_DATABASE}_shard1"
other_db="${CLICKHOUSE_DATABASE}_shard2"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --select_sequential_consistency 1 --database_replicated_allow_replicated_engine_arguments 3 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function show()
{
    sql "SELECT _table, p, count(), sum(k) FROM merge('$db', '^(s|d)$') GROUP BY ALL ORDER BY ALL"
}

# How many entries of the type $2 in the table $1 were committed together with the last entry of the database.
function show_common_commits()
{
    local entry
    entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$db_path/log'")
    sql "SELECT '$2', count() FROM system.zookeeper WHERE path = '${paths[$1]}/log' AND value LIKE '%type: $2%'
        AND czxid IN (SELECT czxid FROM system.zookeeper WHERE path = '$db_path/log/$entry/finished')"
}

for i in 1 2; do sql "CREATE DATABASE ${CLICKHOUSE_DATABASE}_shard$i ENGINE = Replicated('$db_path', 's$i', 'r1')"; done
# A table has the same UUID in each shard, so one server cannot have both. It is enough that the other shard is registered.
sql "DETACH DATABASE $other_db SYNC"
declare -A paths
for table in s d; do
    sql "CREATE TABLE $db.$table (p UInt8, k UInt64)
        ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/{shard}/$table', '{replica}') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
            shared_merge_tree_dropped_parts_lifetime = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    # So that no entry goes before the test has looked at it.
    sql "SYSTEM STOP CLEANUP $db.$table"
    paths[$table]=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$db' AND table = '$table'")
done
sql "INSERT INTO $db.s SELECT number % 2, number FROM numbers(10)"
show

echo "-- move"
sql "ALTER TABLE $db.s MOVE PARTITION 1 TO TABLE $db.d"
show
show_common_commits d "move in"
show_common_commits s "move out"

echo "-- move nothing"
sql "ALTER TABLE $db.s MOVE PARTITION 1 TO TABLE $db.d"
show_common_commits d "move in"

echo "-- truncate, and the reply is lost"
sql "INSERT INTO $db.d VALUES (2, 7)"
sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_after_op"
sql "TRUNCATE TABLE $db.d"
sql "SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_after_op"
show
show_common_commits d drop

echo "-- truncate, and the request is lost"
sql "INSERT INTO $db.d VALUES (2, 8)"
sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_before_op"
sql "TRUNCATE TABLE $db.d"
sql "SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_before_op"
show
show_common_commits d drop

echo "-- truncate an empty table"
sql "TRUNCATE TABLE $db.d"
show_common_commits d drop

echo "-- every entry of the database is finished once"
sql "SELECT count() > 0, countIf(finished != 1) FROM
    (SELECT entry.name, count(done.name) AS finished FROM (SELECT name FROM system.zookeeper WHERE path = '$db_path/log') AS entry
    LEFT JOIN (SELECT splitByChar('/', path)[-2] AS name FROM system.zookeeper
        WHERE path IN (SELECT '$db_path/log/' || name || '/finished' FROM system.zookeeper WHERE path = '$db_path/log') AND name = 's1|r1') AS done
    USING (name) GROUP BY ALL)"

echo "-- refused"
sql "ALTER TABLE $db.s MOVE PARTITION 0 TO TABLE $db.d, DROP PARTITION 0" | grep -o -m1 SUPPORT_IS_DISABLED
# This one does not go through the database.
sql "ALTER TABLE $db.s DROP PARTITION 0"
show

# Without parts and garbage nothing is left behind in the object storage.
for table in s d; do sql "SYSTEM START CLEANUP $db.$table"; done
for table in s d; do
    wait_for "SELECT countIf(value LIKE '%remove: %') = 0 FROM system.zookeeper WHERE path = '${paths[$table]}/log'"
    sql "DROP TABLE $db.$table SYNC"
done
sql "DROP DATABASE $db SYNC"
sql "ATTACH DATABASE $other_db"
sql "DROP DATABASE $other_db SYNC"
