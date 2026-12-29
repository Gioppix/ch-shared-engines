#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# The client also prints log messages of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keeper has lost its data, and somebody has written the definition of the table by hand, with another key. The error says what to do.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t"
settings="storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 1000"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

sql "CREATE TABLE t (a UInt64, b UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY a SETTINGS $settings"
sql "INSERT INTO t SELECT number, 10 - number FROM numbers(10)"
# It returns when the object storage has the log up to it.
sql "ALTER TABLE t ADD COLUMN c UInt64 DEFAULT 7"
uuid=$(sql "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't'")

$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$path' 1000"
sql "DROP TABLE t SYNC"
sql "ATTACH TABLE t UUID '$uuid' (a UInt64, b UInt64, c UInt64 DEFAULT 7) ENGINE = SharedMergeTree('$path', '1') ORDER BY b SETTINGS $settings"
sql "SYSTEM RESTORE REPLICA t FORCE" | grep -oE "Nothing was recovered yet, so DROP TABLE ... SYNC|run the statement in .attach_query.|\(METADATA_MISMATCH\)"

# Exactly what the message says.
sql "DROP TABLE t SYNC"
sql "$(sql "SELECT attach_query FROM system.shared_merge_tree_recoverable WHERE path = '$path' FORMAT TSVRaw")"
sql "SYSTEM RESTORE REPLICA t FORCE"
sql "SELECT sorting_key, uuid = '$uuid' FROM system.tables WHERE database = currentDatabase() AND name = 't'"
sql "INSERT INTO t VALUES (10, 0, 7)"
sql "SELECT count(), sum(a), sum(b), sum(c) FROM t"
