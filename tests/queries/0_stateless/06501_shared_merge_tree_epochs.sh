#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: a failpoint, and SYSTEM DROP REPLICA

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_$CLICKHOUSE_DATABASE"

function clean_up()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash; DROP USER IF EXISTS $user"
}
trap clean_up EXIT

# What other servers and Keeper know about the replicas of a table.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function create()
{
    sql "CREATE TABLE r$1 (k UInt64) ENGINE = SharedMergeTree('$path', '$1') ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
}

# As the table r$1 sees them.
function show()
{
    sql "SELECT replica_name, state, is_local, server_uuid = serverUUID(), epoch != '', last_sign_time > now() - INTERVAL 1 HOUR,
            applied >= 0, entries_behind >= 0, entries_in_use, oldest_entry_in_use, unresolved_attempts, format_version, exception
        FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'r$1' ORDER BY replica_name"
}

function get_entries_behind()
{
    sql "SELECT entries_behind FROM system.shared_merge_tree_epochs
        WHERE database = currentDatabase() AND table = 'r1' AND replica_name = '2'"
}

create 1
create 2
echo "-- both are active"
show 1
show 2

echo "-- the second one is gone like after a crash"
sql "SYSTEM ENABLE FAILPOINT smt_disconnect_like_crash"
sql "DETACH TABLE r2"
sql "SYSTEM DISABLE FAILPOINT smt_disconnect_like_crash"
# The session of the server goes on, so Keeper does not remove this.
epoch=$(sql "SELECT epoch FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'r1' AND replica_name = '2'")
$CLICKHOUSE_KEEPER_CLIENT -q "rm '$path/epochs/$epoch/active'"
show 1
before=$(get_entries_behind)
for i in 1 2 3; do sql "INSERT INTO r1 VALUES ($i)"; done
echo "$(($(get_entries_behind) - before)) more entries behind"
# The first replica writes its own position only every 10 to 20 seconds. With recovery it has joined one entry earlier than the second one, so
# until then it is the one that holds the log.
for _ in {1..600}; do
    holds=$(sql "SELECT holds_cleaning FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'r1' AND replica_name = '2'")
    [[ $holds == 0 ]] || break
    sleep 0.1
done
echo "$holds"
sql "SELECT log_max_index + 1 - log_pointer, absolute_delay, total_replicas, active_replicas, mapSort(replica_is_active), last_queue_update > now() - INTERVAL 1 HOUR,
        last_queue_update_exception, zookeeper_exception
    FROM system.replicas WHERE database = currentDatabase() AND table = 'r1'"

echo "-- it was stopped"
sql "ATTACH TABLE r2"
sql "DETACH TABLE r2"
show 1

echo "-- its name was removed"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "ATTACH TABLE r2"
show 1
sql "SELECT replica_name, state, is_local, server_uuid = serverUUID(), applied, unresolved_attempts, exception LIKE '%The name 2 was removed%'
    FROM system.shared_merge_tree_epochs WHERE database = currentDatabase() AND table = 'r2'"
sql "DROP TABLE r2 SYNC"

echo "-- only with SHOW TABLES"
sql "CREATE USER $user; GRANT SELECT ON system.shared_merge_tree_epochs TO $user"
query="SELECT count() FROM system.shared_merge_tree_epochs WHERE database = '$CLICKHOUSE_DATABASE'"
$CLICKHOUSE_CLIENT --user "$user" -q "$query"
sql "GRANT SHOW TABLES ON $CLICKHOUSE_DATABASE.r1 TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "$query"
# This version does not delete the objects of a dropped table, so the one with rows stays.
