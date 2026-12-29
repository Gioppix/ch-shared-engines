#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Under steady inserts there is always a newer entry in the log. Whoever waits for the head of the log needs only the entries from before
# its request, and must not wait until the inserts stop. The selection of merges is one of them.

answer="$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-answer"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1"
}

function clean_up()
{
    sql "SYSTEM DISABLE FAILPOINT smt_apply_log_pause_before_entry"
    rm -f "$answer"
}
trap clean_up EXIT

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "INSERT INTO t VALUES (0)"

sql "SYSTEM ENABLE FAILPOINT smt_apply_log_pause_before_entry"
sql "INSERT INTO t VALUES (1)"
sql "SYSTEM WAIT FAILPOINT smt_apply_log_pause_before_entry PAUSE"
$CLICKHOUSE_CLIENT --query_id "$CLICKHOUSE_DATABASE-select" --select_sequential_consistency 1 -q "SELECT 'answered', count() >= 2 FROM t" > "$answer" &
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.processes WHERE query_id = '$CLICKHOUSE_DATABASE-select'") == 1 ]] && break
    sleep 0.1
done

# At each step, the next entry is there before the last one is applied.
for i in {2..11}; do
    sql "INSERT INTO t VALUES ($i)"
    sql "SYSTEM NOTIFY FAILPOINT smt_apply_log_pause_before_entry"
    sql "SYSTEM WAIT FAILPOINT smt_apply_log_pause_before_entry PAUSE"
    [[ -s "$answer" ]] && break
done
echo "while the inserts go on: $(cat "$answer")"

sql "SYSTEM DISABLE FAILPOINT smt_apply_log_pause_before_entry"
wait
sql "SELECT count() = $i + 1, max(k) = $i FROM t SETTINGS select_sequential_consistency = 1"
