#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SYSTEM RESTORE REPLICA joins, but the reply is lost. At the next look the name of the replica is there, and that is the success of this
# statement and no reason to refuse it.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_join_lose_reply"' EXIT

for replica in 1 2; do
    sql "CREATE TABLE r$replica (k UInt64) ENGINE = SharedMergeTree('$path', '$replica') ORDER BY k SETTINGS storage_policy = 's3_cache'"
done
sql "INSERT INTO r1 VALUES (99)"
sql "DETACH TABLE r2 SYNC"
sql "SYSTEM DROP REPLICA '2' FROM TABLE r1"
sql "ATTACH TABLE r2"
sql "SELECT name FROM system.zookeeper WHERE path = '$path/members'"

echo "-- restore"
sql "SYSTEM ENABLE FAILPOINT smt_join_lose_reply"
sql "SET send_logs_level = 'information'; SYSTEM RESTORE REPLICA r2" | grep -oE "with [0-9]+ parts and [0-9]+ rows|\([A-Z_]{4,}\)$" | sort -u
sql "SELECT name FROM system.zookeeper WHERE path = '$path/members' ORDER BY name"
sql "SYSTEM SYNC REPLICA r2; SELECT count(), sum(k) FROM r2"
# The failpoint works once, so it has lost the reply.
sql "SELECT enabled FROM system.fail_points WHERE name = 'smt_join_lose_reply'"
