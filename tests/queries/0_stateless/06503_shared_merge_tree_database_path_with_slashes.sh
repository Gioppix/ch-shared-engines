#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database
# no-fasttest: needs S3
# no-replicated-database: creates its own database with this engine

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `Replicated` database removes only some slashes at the end of its path. Its tables can be created all the same, and their record in
# Keeper has the path without them. The table has no rows, because this version does not delete the objects of a dropped table.

db="${CLICKHOUSE_DATABASE}_replicated"
path="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"

function sql()
{
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode none -q "$1" 2>&1
}

sql "CREATE DATABASE $db ENGINE = Replicated('$path////', 's1', 'r1')"
sql "CREATE TABLE $db.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS storage_policy = 's3_cache'"
members=$(sql "SELECT zookeeper_path || '/members' FROM system.replicas WHERE database = '$db' AND table = 't'")
sql "SELECT extract(value, 'database replica: ([^\\\\n]*)') = '$path\ts1\tr1' FROM system.zookeeper WHERE path = '$members'"
sql "DROP DATABASE $db SYNC"
