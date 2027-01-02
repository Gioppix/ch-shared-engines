#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Before each part, an insert waits until the replica has applied the log entry of its last part, so that this part counts for
# `max_table_size_rows`. It only did that between the parts of one block. So an insert of many blocks went on while the replica was
# behind with the log, and exceeded the limit by many parts.

path=/clickhouse/tables/$CLICKHOUSE_DATABASE/t

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1"
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"' EXIT

function count_entries()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/log'"
}

sql "CREATE TABLE t (x UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY x
    SETTINGS storage_policy = 's3_cache', max_table_size_rows = 1, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
before=$(count_entries)

sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "INSERT INTO t SELECT number FROM numbers(20) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1,
    max_insert_threads = 1" > "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME" 2>&1 &
for _ in {1..600}; do
    [[ $(count_entries) -gt $before ]] && break
    sleep 0.1
done
# The replica does not apply the first part for 3 seconds. The insert waits up to 10 seconds for that.
sql "SELECT sleep(3) FORMAT Null; SYSTEM DISABLE FAILPOINT smt_updater_pause"
wait
grep -o -m 1 TABLE_SIZE_LIMIT_EXCEEDED "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME"

sql "SYSTEM SYNC REPLICA t"
echo "the second part exceeds the limit and is accepted, the third one is refused: $(sql "SELECT count() FROM t") rows"
