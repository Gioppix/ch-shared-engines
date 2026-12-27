#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: SYSTEM DROP REPLICA. The style check asks for it, also if only one table is concerned

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The name of a replica was removed, and then the table was altered. SYSTEM RESTORE REPLICA takes the new structure from Keeper.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --alter_sync 1 --mutations_sync 1 --select_sequential_consistency 1 -q "$1" 2>&1
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64, a UInt64, b UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache'"
done
sql "INSERT INTO r1 SELECT number, number + 10, number + 20 FROM numbers(3)"
sql "DETACH TABLE r2"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "ALTER TABLE r1 RENAME COLUMN a TO c, DROP COLUMN b"
sql "ALTER TABLE r1 ADD COLUMN b String DEFAULT 'new'"
sql "INSERT INTO r1 VALUES (3, 13, 'inserted')"

sql "ATTACH TABLE r2"
sql "SYSTEM RESTORE REPLICA r2"
sql "SELECT * FROM r2 ORDER BY k"
sql "SELECT name, type, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 'r2' ORDER BY position"
sql "INSERT INTO r2 (k, c) VALUES (4, 14)"
sql "ALTER TABLE r2 ADD COLUMN d UInt64 DEFAULT k"
sql "SELECT * FROM r1 ORDER BY k DESC LIMIT 1"

for i in 1 2; do sql "SYSTEM STOP MERGES r$i"; done
