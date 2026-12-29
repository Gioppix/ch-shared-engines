#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part that is older than a column has no values for it. A table with another definition would calculate others, so RESTORE refuses it.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 2 --alter_sync 2 -q "$1" 2>&1 < /dev/null
}

function backup()
{
    echo "Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1')"
}

# Restores the backup `$2` into a table with these columns.
i=0
function restore()
{
    i=$((i + 1))
    sql "CREATE TABLE r$i (k UInt64, $3) ENGINE = SharedMergeTree('$path/r$i', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
    echo "$1: $(sql "RESTORE TABLE t AS r$i FROM $(backup "$2") SETTINGS allow_different_table_def = 1" |
        grep -oE "RESTORED|would calculate others: [^.]*|\([A-Z_]+\)$" | paste -sd ' ')"
}

sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path/t', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "INSERT INTO t VALUES (3)"
sql "ALTER TABLE t ADD COLUMN l UInt64 ALIAS k + 1, ADD COLUMN x UInt64 DEFAULT k * 7, ADD COLUMN y UInt64 DEFAULT l"
sql "BACKUP TABLE t TO $(backup old)" | cut -f 2
restore "the same" old "l UInt64 ALIAS k + 1, x UInt64 DEFAULT k * 7, y UInt64 DEFAULT l"
sql "SELECT * FROM r1"
restore "another column" old "l UInt64 ALIAS k + 1, x UInt64 DEFAULT k * 7, y UInt64 DEFAULT l, z UInt64 DEFAULT 5"
sql "SELECT * FROM r2"
restore "another default" old "l UInt64 ALIAS k + 1, x UInt64 DEFAULT k * 8, y UInt64 DEFAULT l"
restore "no default" old "l UInt64 ALIAS k + 1, x UInt64, y UInt64 DEFAULT l"
restore "another type" old "l UInt64 ALIAS k + 1, x UInt8 DEFAULT k * 7, y UInt64 DEFAULT l"
restore "another alias" old "l UInt64 ALIAS k + 2, x UInt64 DEFAULT k * 7, y UInt64 DEFAULT l"

sql "ALTER TABLE t MATERIALIZE COLUMN x"
sql "ALTER TABLE t MATERIALIZE COLUMN y"
sql "BACKUP TABLE t TO $(backup new)" | cut -f 2
restore "the parts have the values" new "l UInt64 ALIAS k + 2, x UInt64 DEFAULT k * 8, y UInt64 DEFAULT l"
sql "SELECT * FROM r7"
# The tables stay, so that the audit finds the record of each object.
