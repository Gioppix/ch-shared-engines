#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# While a replica still needs removed parts, the cleaners must not ask Keeper again and again. When it does not need them any more, they go soon.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_backup_pause_before_open"' EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    until [[ $(sql "$1") == "$2" ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.2
    done
}

# Each round takes the lease, and each look at Keeper reads the node `retired`.
function count_requests()
{
    sql "SYSTEM FLUSH LOGS aggregated_zookeeper_log"
    sql "SELECT sumIf(count, operation = 'Create'), sumIf(count, operation = 'Exists') FROM system.aggregated_zookeeper_log
        WHERE parent_path = '$path' AND component = 'SharedMergeTreeCleaner::run' FORMAT TSV"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
            old_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
done
sql "INSERT INTO r1 VALUES (1)"
sql "INSERT INTO r1 VALUES (2)"
sql "SYSTEM SYNC REPLICA r2"

sql "SYSTEM ENABLE FAILPOINT smt_backup_pause_before_open"
sql "BACKUP TABLE r2 TO Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME')" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log" &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_backup_pause_before_open PAUSE"
sql "OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1"

echo "-- only the merge and an empty entry are left"
entries="SELECT count() FROM system.zookeeper WHERE path = '$path/log'"
wait_for "$entries" 2
sql "$entries"
# The last round and the next look, which still see changes.
sleep 5
read -r rounds_before looks_before < <(count_requests)
sleep 25
read -r rounds looks < <(count_requests)
echo "rounds: $((rounds - rounds_before <= 2)), looks: $((looks - looks_before <= 12))"
sql "$entries"

echo "-- the backup is done"
sql "SYSTEM DISABLE FAILPOINT smt_backup_pause_before_open"
wait
cut -f2 "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME.log"
wait_for "$entries" 1
sql "$entries"
sql "SELECT arraySort(groupArray(k)) FROM r2"
