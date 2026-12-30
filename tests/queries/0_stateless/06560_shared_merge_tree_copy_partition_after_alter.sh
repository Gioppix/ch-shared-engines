#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ATTACH PARTITION FROM`, `REPLACE PARTITION FROM` and `MOVE PARTITION` take only parts that have every `ALTER` behind them. Nothing would
# ever change the copy, so its values would be lost or come back later.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --alter_sync 2 --mutations_sync 2 -q "$1" 2>&1
}

function get_error() { grep -oE '\([A-Z_]{8,}\)' | tail -n 1 | grep . || echo ok; }

trap 'sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit; SYSTEM DISABLE FAILPOINT smt_move_partition_pause_after_copy"' EXIT

function create()
{
    sql "CREATE TABLE $1 (p UInt8, k UInt64, $2) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0"
}

# The three statements, each in a partition of its own.
function copy()
{
    echo "$3: $(sql "ALTER TABLE $2 ATTACH PARTITION 1 FROM $1" | get_error) $(sql "ALTER TABLE $2 REPLACE PARTITION 2 FROM $1" | get_error) $(sql "ALTER TABLE $1 MOVE PARTITION 3 TO TABLE $2" | get_error)"
}

echo "-- a new column whose default is the same or another one"
create added "a UInt64"
sql "INSERT INTO added SELECT 1 + number % 3, number, number FROM numbers(9)"
sql "ALTER TABLE added ADD COLUMN x UInt64 DEFAULT a + 1"
create other_default "a UInt64, x UInt64 DEFAULT a + 2"
copy added other_default "other default"
create same_default "a UInt64, x UInt64 DEFAULT a + 1"
copy added same_default "same default"
sql "SELECT p, sum(a), sum(x) FROM same_default GROUP BY p ORDER BY p"
create materialized "a UInt64"
sql "INSERT INTO materialized SELECT 1 + number % 3, number, number FROM numbers(9)"
sql "ALTER TABLE materialized ADD COLUMN x UInt64 DEFAULT a + 1"
sql "ALTER TABLE materialized MATERIALIZE COLUMN x"
copy materialized other_default "other default, but with stored values"
sql "SELECT p, sum(a), sum(x) FROM other_default GROUP BY p ORDER BY p"

echo "-- the mutation of an ALTER has not reached the parts"
create renamed "a UInt64"
sql "INSERT INTO renamed SELECT 1 + number % 3, number, number FROM numbers(9)"
sql "SYSTEM STOP MERGES renamed"
sql "ALTER TABLE renamed RENAME COLUMN a TO b SETTINGS alter_sync = 0"
create new_name "b UInt64"
copy renamed new_name "waiting"
sql "SYSTEM START MERGES renamed"
# `WHERE 0` would affect no partition, and then there is nothing to wait for.
sql "ALTER TABLE renamed DELETE WHERE k = 100"
copy renamed new_name "done"
sql "SELECT p, sum(b) FROM new_name GROUP BY p ORDER BY p"
sql "ALTER TABLE new_name RENAME COLUMN b TO c"
sql "SELECT p, sum(c) FROM new_name GROUP BY p ORDER BY p"

echo "-- the mutation was killed"
create killed "a UInt64"
sql "INSERT INTO killed SELECT 1 + number % 3, number, number FROM numbers(9)"
sql "SYSTEM STOP MERGES killed"
sql "ALTER TABLE killed MODIFY COLUMN a String SETTINGS alter_sync = 0"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'killed' FORMAT Null"
create strings "a String"
copy killed strings "killed"
sql "SYSTEM START MERGES killed"
sql "OPTIMIZE TABLE killed FINAL"
copy killed strings "after OPTIMIZE"
sql "SELECT p, groupArray(a) FROM (SELECT * FROM strings ORDER BY p, k) GROUP BY p ORDER BY p"

echo "-- a column is cleared in a partition"
create cleared "a UInt64"
sql "INSERT INTO cleared SELECT 1 + number % 3, number, number + 1 FROM numbers(9)"
sql "SYSTEM STOP MERGES cleared"
sql "ALTER TABLE cleared CLEAR COLUMN a IN PARTITION 1 SETTINGS alter_sync = 0"
create not_cleared "a UInt64"
for alter in "not_cleared ATTACH PARTITION 1 FROM cleared" "not_cleared REPLACE PARTITION 1 FROM cleared" "cleared MOVE PARTITION 1 TO TABLE not_cleared"; do
    sql "ALTER TABLE $alter" | get_error
done
sql "SYSTEM START MERGES cleared"

echo "-- an ALTER comes while the parts are copied"
create source "a UInt64"
create target "a UInt64"
sql "INSERT INTO source SELECT 1 + number % 3, number, number FROM numbers(9)"
sql "SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_commit"
sql "ALTER TABLE target REPLACE PARTITION 1 FROM source" | get_error &
sql "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_commit PAUSE"
# Its mutation waits for the block numbers of the other statement.
sql "ALTER TABLE target RENAME COLUMN a TO b SETTINGS alter_sync = 0"
sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit"
wait
sql "ALTER TABLE target RENAME COLUMN b TO a"
sql "SYSTEM ENABLE FAILPOINT smt_move_partition_pause_after_copy"
sql "ALTER TABLE source MOVE PARTITION 1 TO TABLE target" | get_error &
sql "SYSTEM WAIT FAILPOINT smt_move_partition_pause_after_copy PAUSE"
sql "ALTER TABLE source RENAME COLUMN a TO b"
sql "SYSTEM DISABLE FAILPOINT smt_move_partition_pause_after_copy"
wait
sql "SELECT (SELECT count() FROM source), (SELECT count() FROM target)"

echo "-- the bounds of a TTL"
for table in expired longer; do
    sql "CREATE TABLE $table (d DateTime, k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$table', '1') ORDER BY k TTL d + INTERVAL 1 DAY
        SETTINGS storage_policy = 's3_cache', merge_with_ttl_timeout = 0"
    sql "SYSTEM STOP MERGES $table"
done
sql "INSERT INTO expired SELECT now() - INTERVAL 10 DAY, number FROM numbers(5) SETTINGS optimize_on_insert = 0"
for table in expired longer; do sql "ALTER TABLE $table MODIFY TTL d + INTERVAL 50 YEAR SETTINGS materialize_ttl_after_modify = 0"; done
sql "ALTER TABLE longer ATTACH PARTITION tuple() FROM expired"
sql "SELECT 'the same hash', countDistinct(hash), countIf(hash != '') FROM (SELECT extract(value, 'ttl hash: ([0-9a-f]+)') AS hash FROM system.zookeeper
    WHERE path IN ('/clickhouse/tables/$CLICKHOUSE_DATABASE/expired/parts', '/clickhouse/tables/$CLICKHOUSE_DATABASE/longer/parts'))"
sql "SYSTEM START MERGES longer"
sql "OPTIMIZE TABLE longer FINAL"
sql "SELECT count() FROM longer"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
