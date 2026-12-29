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
    sql "SELECT absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'"
}

for replica in 1 2; do
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "INSERT INTO r1 VALUES (1)"
sql "SYSTEM SYNC REPLICA r2"
echo "at the head: $(get_delay)"

sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "INSERT INTO r1 VALUES (2)"
for _ in {1..300}; do
    delay=$(get_delay)
    [[ $delay -ge 2 ]] && break
    sleep 0.1
done
[[ $delay -ge 2 ]] && echo "the updater does not run: the delay grows" || echo "the updater does not run: $delay"

sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
sql "SYSTEM SYNC REPLICA r2"
echo "at the head again: $(get_delay)"
sql "SELECT count() FROM r2"
