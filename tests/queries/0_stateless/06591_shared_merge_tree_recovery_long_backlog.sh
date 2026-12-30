#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The object storage does not have the last entries of the log yet, and they are too long for one object. A statement that waits until its own
# entry is there needs several of them.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

sql "CREATE TABLE t (s String) ENGINE = SharedMergeTree('$path', '1') PARTITION BY s ORDER BY tuple()
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
# Each part has an entry of its own, which contains the value of the partition three times.
sql "INSERT INTO t SELECT repeat(char(33 + number), 60000) FROM numbers(60) SETTINGS max_partitions_per_insert_block = 100"
bytes=$(sql "SELECT sum(length(value)) FROM system.zookeeper WHERE path = '$path/log'")
[[ $bytes -gt 9000000 ]] || echo "the log has only $bytes bytes"

partition=$(sql "SELECT min(partition_id) FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active")
sql "ALTER TABLE t DROP PARTITION ID '$partition'"
sql "SELECT (SELECT toUInt64(extract(value, 'position: ([0-9]+)')) FROM system.zookeeper WHERE path = '$path' AND name = 'recovery')
    = (SELECT max(toUInt64(substring(name, 5))) FROM system.zookeeper WHERE path = '$path/log')"
directory=$(sql "SELECT concat(extract(value, 'endpoint: ([^\n]*)'), '/', extract(value, 'bucket: ([^\n]*)'), '/', extract(value, 'prefix: ([^\n]*)'), '/recovery/', name)
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%') FORMAT TSV" | sed -E 's|([^:])/+|\1/|g')
sql "SELECT count() > 1 FROM s3('$directory/delta-*', 'clickhouse', 'clickhouse', 'One')"

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "DETACH TABLE t"
sql "ATTACH TABLE t"
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SELECT count(), uniqExact(s), countIf(_partition_id = '$partition') FROM t"
sql "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't'"
