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

# A `Replicated` database with two shards executes `TRUNCATE` and `MOVE PARTITION` once in each shard. The commit of the table also
# finishes the entry of the database. Otherwise, if a server died between the two, another replica would execute the statement again.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
db_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"
shard1="${CLICKHOUSE_DATABASE}_shard1"
shard2="${CLICKHOUSE_DATABASE}_shard2"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --select_sequential_consistency 1 --database_replicated_allow_replicated_engine_arguments 1 -q "$1" 2>&1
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
    sql "SELECT splitByChar('_', _database)[-1], _table, p, count(), sum(k)
        FROM (SELECT * FROM merge(REGEXP('$CLICKHOUSE_DATABASE.*_shard'), '^(s|d)$')) GROUP BY ALL ORDER BY ALL"
}

# How many tables have an entry of the type $1 that was committed together with the last entry of the database.
function show_common_commits()
{
    local entry
    entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$db_path/log'")
    sql "SELECT count() FROM system.zookeeper
        WHERE path IN ('$path/$shard1/s/log', '$path/$shard2/s/log', '$path/$shard1/d/log', '$path/$shard2/d/log') AND value LIKE '%type: $1%'
            AND czxid IN (SELECT czxid FROM system.zookeeper WHERE path = '$db_path/log/$entry/finished')"
}

for i in 1 2; do sql "CREATE DATABASE ${CLICKHOUSE_DATABASE}_shard$i ENGINE = Replicated('$db_path', 's$i', 'r1')"; done
for table in s d; do
    sql "CREATE TABLE $shard1.$table (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/{database}/$table', '1') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
            shared_merge_tree_dropped_parts_lifetime = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
for shard in $shard1 $shard2; do
    for table in s d; do sql "SYSTEM STOP CLEANUP $shard.$table"; done
done
sql "INSERT INTO $shard1.s SELECT number % 2, number FROM numbers(10)"
sql "INSERT INTO $shard2.s SELECT number % 2, number + 100 FROM numbers(10)"
show

echo "-- move"
sql "ALTER TABLE $shard1.s MOVE PARTITION 1 TO TABLE $shard1.d"
show
show_common_commits "move in"
show_common_commits "move out"

echo "-- move nothing"
sql "ALTER TABLE $shard1.s MOVE PARTITION 1 TO TABLE $shard1.d"
show_common_commits "move in"

echo "-- truncate, and in one of the shards the reply is lost"
sql "INSERT INTO $shard1.d VALUES (2, 7)"
sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_after_op"
sql "TRUNCATE TABLE $shard2.d"
sql "SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_after_op"
show
show_common_commits drop

echo "-- truncate an empty table, and in one of the shards the request is lost"
sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_before_op"
sql "TRUNCATE TABLE $shard1.d"
sql "SYSTEM DISABLE FAILPOINT smt_commit_partition_zk_fail_before_op"
show_common_commits drop

echo "-- refused"
sql "ALTER TABLE $shard1.s MOVE PARTITION 0 TO TABLE $shard1.d, DROP PARTITION 0" | grep -o -m1 SUPPORT_IS_DISABLED
# This one does not go through the database.
sql "ALTER TABLE $shard1.s DROP PARTITION 0"
show

# Without parts and garbage nothing is left behind.
sql "TRUNCATE TABLE $shard1.s"
for shard in $shard1 $shard2; do
    for table in s d; do sql "SYSTEM START CLEANUP $shard.$table"; done
done
for shard in $shard1 $shard2; do
    for table in s d; do
        wait_for "SELECT countIf(value LIKE '%remove: %') = 0 FROM system.zookeeper WHERE path = '$path/$shard/$table/log'"
    done
done
for shard in $shard1 $shard2; do sql "DROP DATABASE $shard SYNC"; done
