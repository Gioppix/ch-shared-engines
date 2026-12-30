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

# A `Replicated` database with several shards executes each `ALTER` and each mutation once in each shard. The commit of the table also marks the
# entry of the database as executed. Otherwise, if a server died between the two, another replica would execute the statement again.
# Several servers are in the integration test test_shared_merge_tree.

db_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"
db="${CLICKHOUSE_DATABASE}_shard1"
other_db="${CLICKHOUSE_DATABASE}_shard2"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --insert_keeper_fault_injection_probability 0 --async_insert 0 \
        --select_sequential_consistency 1 --database_replicated_allow_replicated_engine_arguments 3 "${@:2}" -q "$1" 2>&1
}

function disable_failpoints()
{
    sql "SYSTEM DISABLE FAILPOINT smt_commit_alter_zk_fail_after_op"
    sql "SYSTEM DISABLE FAILPOINT smt_commit_alter_zk_fail_before_op"
}
trap disable_failpoints EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        [[ -n $2 ]] && sql "$2" > /dev/null
        sleep 0.1
    done
    echo "timeout: $1"
}

# The entries in the log of the table that were committed together with the last entry of the database, whether the same commit has changed the
# definition of the table for new replicas, and how many replicas have finished the entry.
function show_commit()
{
    local entry
    entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$db_path/log'")
    sql "WITH (SELECT czxid FROM system.zookeeper WHERE path = '$db_path/log/$entry/shards/s1' AND name = 'executed') AS commit
        SELECT '$1', (SELECT groupArray(extract(value, 'type: (\\w+)')) FROM system.zookeeper WHERE path = '$table_path/log' AND czxid = commit),
            (SELECT mzxid = commit FROM system.zookeeper WHERE path = '$db_path/metadata' AND name = 't'),
            (SELECT count() FROM system.zookeeper WHERE path = '$db_path/log/$entry/finished')"
}

function get_digest()
{
    sql "SELECT value FROM system.zookeeper WHERE path = '$db_path/replicas/s1|r1' AND name = 'digest'"
}

for i in 1 2; do sql "CREATE DATABASE ${CLICKHOUSE_DATABASE}_shard$i ENGINE = Replicated('$db_path', 's$i', 'r1')"; done
# A table has the same UUID in each shard, so one server cannot have both. It is enough that the other shard is registered.
sql "DETACH DATABASE $other_db"

for recovery in 0 10000; do
    echo "-- recovery period $recovery"
    settings="storage_policy = 's3_cache', index_granularity = 8192, index_granularity_bytes = 10485760,
        shared_merge_tree_recovery_period_seconds = $recovery"
    sql "CREATE TABLE $db.t (k UInt64, v UInt64, s String)
        ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/{shard}/t$recovery', '{replica}') ORDER BY k SETTINGS $settings"
    # So that no entry goes before the test has looked at it.
    sql "SYSTEM STOP CLEANUP $db.t"
    table_path=$(sql "SELECT zookeeper_path FROM system.replicas WHERE database = '$db' AND table = 't'")
    sql "INSERT INTO $db.t VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')"

    echo "-- mutations"
    sql "ALTER TABLE $db.t UPDATE v = v + 1 WHERE 1" --mutations_sync 1
    show_commit update
    sql "SYSTEM ENABLE FAILPOINT smt_commit_alter_zk_fail_after_op"
    sql "ALTER TABLE $db.t UPDATE v = v + 1 WHERE 1" --mutations_sync 1
    show_commit "update, the reply is lost"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_alter_zk_fail_before_op"
    sql "ALTER TABLE $db.t UPDATE v = v + 1 WHERE 1" --mutations_sync 1
    show_commit "update, the request is lost"
    sql "DELETE FROM $db.t WHERE k = 1"
    show_commit "lightweight delete"
    sql "ALTER TABLE $db.t DELETE WHERE k = 2" --mutations_sync 1
    show_commit delete
    sql "SELECT * FROM $db.t"

    echo "-- changes of the structure"
    sql "ALTER TABLE $db.t ADD COLUMN c UInt64 DEFAULT v COMMENT 'a comment'"
    show_commit add
    sql "SYSTEM ENABLE FAILPOINT smt_commit_alter_zk_fail_after_op"
    sql "ALTER TABLE $db.t ADD INDEX i s TYPE set(10)"
    show_commit "add index, the reply is lost"
    sql "ALTER TABLE $db.t DROP INDEX i"
    show_commit "drop index"
    sql "ALTER TABLE $db.t RENAME COLUMN c TO d"
    show_commit rename
    sql "SYSTEM ENABLE FAILPOINT smt_commit_alter_zk_fail_after_op"
    sql "ALTER TABLE $db.t MODIFY COLUMN v String"
    show_commit "modify, the reply is lost"
    sql "ALTER TABLE $db.t DROP COLUMN s"
    show_commit drop
    sql "ALTER TABLE $db.t ADD COLUMN IF NOT EXISTS d UInt64"
    show_commit nothing
    sql "ALTER TABLE $db.t MODIFY COMMENT 'of the table'"
    sql "ALTER TABLE $db.t MODIFY SETTING merge_max_block_size = 8000"
    sql "SELECT name, type, default_expression, comment FROM system.columns WHERE database = '$db' AND table = 't'"
    sql "SELECT * FROM $db.t"
    # In the file on this server, and in the metadata of the database.
    sql "WITH replaceRegexpOne(create_table_query, '^[^(]*', '') AS local,
            (SELECT replaceRegexpOne(formatQuerySingleLine(value), '^[^(]*', '') FROM system.zookeeper WHERE path = '$db_path/metadata' AND name = 't') AS common
        SELECT 'the definitions are equal', local = common FROM system.tables WHERE database = '$db' AND name = 't'"

    echo "-- settings together with the structure"
    sql "ALTER TABLE $db.t ADD COLUMN x UInt8, MODIFY SETTING merge_max_block_size = 9000" | grep -o -m1 QUERY_IS_PROHIBITED
    sql "ALTER TABLE $db.t ADD COLUMN x UInt8, MODIFY COMMENT 'other'" | grep -o -m1 QUERY_IS_PROHIBITED
    sql "SELECT count() FROM system.columns WHERE database = '$db' AND table = 't' AND name = 'x'"

    echo "-- through a table of another database"
    sql "CREATE TABLE alias$recovery ENGINE = Alias('$db', 't')"
    sql "ALTER TABLE alias$recovery ADD COLUMN x UInt8" | grep -o -m1 NOT_IMPLEMENTED
    sql "DROP TABLE alias$recovery"

    echo "-- an ALTER that waits for its mutation does not stop the other statements"
    sql "ALTER TABLE $db.t MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    query_id="${CLICKHOUSE_DATABASE}_waits_$recovery"
    { sql "ALTER TABLE $db.t MODIFY COLUMN v UInt64" --query_id "$query_id" | grep -o -m1 "The ALTER was committed nevertheless"; } &
    wait_for "SELECT type = 'UInt64' FROM system.columns WHERE database = '$db' AND table = 't' AND name = 'v'"
    sql "CREATE TABLE $db.next (k UInt64) ENGINE = MergeTree ORDER BY k" --database_replicated_initial_query_timeout_sec 30
    sql "DROP TABLE $db.next" --database_replicated_initial_query_timeout_sec 30
    sql "SELECT 'waits', count() FROM system.processes WHERE query_id = '$query_id'"
    # The digest is the checksum of the definitions. With a wrong one, the database would take this replica for a lost one.
    digest=$(get_digest)
    # This ends the ALTER, but it can still hold the table for a moment.
    wait_for "SELECT count() = 0 FROM system.databases WHERE name = '$db'" "DETACH DATABASE $db"
    wait
    sql "ATTACH DATABASE $db"
    wait_for "SELECT count() FROM system.zookeeper WHERE path = '$db_path/replicas/s1|r1' AND name = 'active'"
    [[ $(get_digest) == "$digest" ]] || echo "another digest"
    sql "ALTER TABLE $db.t MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
    wait_for "SELECT count() = 0 FROM system.mutations WHERE database = '$db' AND table = 't' AND NOT is_done"
    sql "SELECT * FROM $db.t"

    # The audit after the test reads the table of a replica outside of the database.
    sql "CREATE TABLE t$recovery (k UInt64, v UInt64, d UInt64 DEFAULT v COMMENT 'a comment')
        ENGINE = SharedMergeTree('$table_path', 'observer') ORDER BY k
        SETTINGS $settings, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    sql "DROP TABLE $db.t SYNC"
done

echo "-- an alias in the database leads to a table outside of it"
one_shard_path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/one_shard"
one_shard_db="${CLICKHOUSE_DATABASE}_one_shard"
sql "CREATE DATABASE $one_shard_db ENGINE = Replicated('$one_shard_path', 's1', 'r1')"
sql "CREATE TABLE outside (k UInt64, v UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/outside', '1')
    ORDER BY k SETTINGS storage_policy = 's3_cache'"
# With several shards, each of them executes the statement in the same table. So the commit creates a node for the table in the entry.
i=0
for name in "$db" "$one_shard_db"; do
    ((++i))
    path=$([[ $i == 1 ]] && echo "$db_path" || echo "$one_shard_path")
    sql "CREATE TABLE $name.outside ENGINE = Alias('$CLICKHOUSE_DATABASE', 'outside')"
    sql "INSERT INTO outside (k, v) VALUES (1, 10)"
    sql "ALTER TABLE $name.outside MODIFY COMMENT 'through the database $i'"
    for statement in "ALTER TABLE $name.outside ADD COLUMN c$i UInt64 DEFAULT $i" "ALTER TABLE $name.outside UPDATE v = v + 1 WHERE 1" \
        "TRUNCATE TABLE $name.outside"; do
        sql "SELECT * FROM outside"
        sql "$statement" --mutations_sync 1
        entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/log'")
        sql "WITH (SELECT czxid FROM system.zookeeper WHERE path = '$path/log/$entry/shards/s1' AND name = 'executed') AS commit
            SELECT 'tables that contain it', countIf(czxid = commit) FROM system.zookeeper WHERE path = '$path/log/$entry/executed_tables'"
    done
    sql "SELECT count() FROM outside"
    sql "SELECT comment FROM system.tables WHERE database = currentDatabase() AND name = 'outside'"
done
# Under the same name, the database has the definition of the alias. It must not get the one of the table.
sql "SELECT path = '$one_shard_path/metadata', extract(value, 'ENGINE = (\\w+)') FROM system.zookeeper
    WHERE path IN ('$one_shard_path/metadata', '$db_path/metadata') AND name = 'outside' ORDER BY ALL"
sql "INSERT INTO outside (k, v) VALUES (2, 20)"
sql "ALTER TABLE outside MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "DROP DATABASE $one_shard_db SYNC"
sql "SELECT * FROM outside"

echo "-- every entry that was executed is also finished"
sql "SELECT count() > 20, countIf(finished != 1) FROM
    (SELECT replaceOne(path, '/shards/s1', '') AS entry FROM system.zookeeper
        WHERE path IN (SELECT '$db_path/log/' || name || '/shards/s1' FROM system.zookeeper WHERE path = '$db_path/log') AND name = 'executed') AS executed
    LEFT JOIN (SELECT replaceOne(path, '/finished', '') AS entry, count() AS finished FROM system.zookeeper
        WHERE path IN (SELECT '$db_path/log/' || name || '/finished' FROM system.zookeeper WHERE path = '$db_path/log') GROUP BY entry) AS done
    USING (entry)"

sql "DROP DATABASE $db SYNC"
sql "ATTACH DATABASE $other_db"
sql "DROP DATABASE $other_db SYNC"
