#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints, and SYSTEM RECONNECT ZOOKEEPER
# long: a replica writes its position every 10 to 20 seconds, and a sweep needs it

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement on a partition loses the reply to its commit together with the session. The next session says that the entry is not there, so the
# statement copies the part again. The objects of the first copy stay, because Keeper can have started with an older copy of its data in between.
# A sweep deletes them.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_commit_partition_zk_fail_before_op smt_orphans_have_no_lifetime; do sql "SYSTEM DISABLE FAILPOINT $name"; done
}
trap disable_failpoints EXIT

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

function count_messages()
{
    sql "SYSTEM FLUSH LOGS text_log"
    sql "SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time_microseconds >= '$start'
        AND position(logger_name, '$CLICKHOUSE_DATABASE.t ') > 0 AND message LIKE '$1'"
}

function wait_for_message()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ -n $2 ]] && sql "$2"
        [[ $(count_messages "$1") != 0 ]] && return
        sleep 0.5
    done
    echo "timeout: $1"
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
sql "CREATE TABLE source (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO source SELECT number FROM numbers(10)"
sql "INSERT INTO t VALUES (1000)"

incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'")
url=$(sed -E 's|([^:])/+|\1/|g' <<< "$url")

function count_copies()
{
    sql "SELECT uniqExact(extract(_path, '/(c[0-9]+)/')), 'copies' FROM s3('${url}*/$incarnation/*/c*/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')"
}

start=$(sql "SELECT now64(6)")
owner=$(sql "SELECT sum(ephemeralOwner) FROM system.zookeeper WHERE path IN (SELECT concat('$path/epochs/', name) FROM system.zookeeper WHERE path = '$path/epochs') AND name = 'active'")
sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_before_op"
# The statement waits so long before it asks again that the next session is there.
sql "ALTER TABLE t REPLACE PARTITION ID 'all' FROM source
    SETTINGS keeper_max_retries = 20, keeper_retry_initial_backoff_ms = 20000, keeper_retry_max_backoff_ms = 20000" &
wait_for_message '%PartitionStatement: will retry due to error%'
sql "SYSTEM RECONNECT ZOOKEEPER"
wait_for "SELECT sum(ephemeralOwner) NOT IN (0, $owner) FROM system.zookeeper
    WHERE path IN (SELECT concat('$path/epochs/', name) FROM system.zookeeper WHERE path = '$path/epochs') AND name = 'active'"
wait
sql "SELECT count(), sum(k) FROM t"
count_copies

sql "SYSTEM ENABLE FAILPOINT smt_orphans_have_no_lifetime"
wait_for_message 'The sweep has deleted the objects of 1 parts%' "SYSTEM START CLEANUP t"
sql "SYSTEM DISABLE FAILPOINT smt_orphans_have_no_lifetime"
count_copies
sql "SELECT count(), sum(k) FROM t SETTINGS enable_filesystem_cache = 0"

# The audit after the tests expects only objects of `SharedMergeTree` in the bucket.
sql "DROP TABLE source SYNC"
# `SYNC` does not wait until the objects are deleted, and the audit would find them.
sql "SYSTEM WAIT BLOBS CLEANUP 's3_cache'"
