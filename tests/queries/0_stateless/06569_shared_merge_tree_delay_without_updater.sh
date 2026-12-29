#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A replica whose updater does not run, for example because it gets no thread, has not read the newer entries of the log. It is behind all
# the same, and `absolute_delay` has to show that: an alert and the choice of a replica for distributed queries depend on it.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1"
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"' EXIT

function get_delay()
{
    sql "SELECT absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = '$1'"
}

function wait_for_delay()
{
    local table=$1 seconds=$2 delay
    for _ in {1..300}; do
        delay=$(get_delay "$table")
        [[ $delay -ge $seconds ]] && return
        sleep 0.1
    done
    echo "the delay of $table is only $delay"
}

for replica in 1 2 3; do
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "INSERT INTO r1 VALUES (1)"
sql "SYSTEM SYNC REPLICA r2"
echo "at the head: $(get_delay r2)"

sql "DETACH TABLE r3"
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "ATTACH TABLE r3"
sql "INSERT INTO r1 VALUES (2)"
wait_for_delay r2 2
echo "the updater does not run any more: the delay grows"
wait_for_delay r3 2
echo "it has not run since the table was attached: the delay grows"

wait_for_delay r2 5
smallest=1000
for _ in {1..20}; do
    # Often the table is still readonly here.
    delay=$(sql "SYSTEM RECONNECT ZOOKEEPER; SELECT absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'")
    [[ $delay -lt $smallest ]] && smallest=$delay
done
[[ $smallest -ge 5 ]] && echo "between two sessions: the delay goes on" || echo "between two sessions: $smallest"
# Works only in the new session.
sql "INSERT INTO r2 VALUES (3)"
delay=$(get_delay r2)
[[ $delay -ge 5 ]] && echo "in a new session: the delay goes on" || echo "in a new session: $delay"

sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
for replica in 2 3; do
    sql "SYSTEM SYNC REPLICA r$replica"
    echo "at the head again: $(get_delay r$replica)"
    sql "SELECT count() FROM r$replica"
done
