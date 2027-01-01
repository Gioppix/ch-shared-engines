#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `ALTER` of a `SharedMergeTree` that changes no existing part is one entry of the log. Every replica applies it before the parts
# that were written after it.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
settings="SETTINGS storage_policy = 's3_cache', merge_with_ttl_timeout = 0, old_parts_lifetime = 50, cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --materialize_ttl_after_modify 0 --allow_suspicious_primary_key 0 -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Only the name of the error.
function error_of()
{
    sql "$1" | grep -oE -m1 'CANNOT_ASSIGN_ALTER|METADATA_MISMATCH|NOT_IMPLEMENTED|INCOMPATIBLE_COLUMNS|UNKNOWN_STATUS_OF_TRANSACTION|CORRUPTED_DATA|DUPLICATE_COLUMN|ALTER_OF_COLUMN_IS_FORBIDDEN'
}

function disable_failpoints()
{
    for name in smt_insert_pause_before_commit smt_alter_pause_before_commit smt_updater_task_pause; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
}
trap disable_failpoints EXIT

# The structure in memory and in the definition on disk, for each of the replicas.
function show_structure()
{
    for table in "$@"; do
        sql "SELECT '$table', arrayStringConcat(groupArray(name || ' ' || type || ' ' || default_expression), ', ') FROM
            (SELECT * FROM system.columns WHERE database = currentDatabase() AND table = '$table' ORDER BY position)"
        sql "SELECT sorting_key, primary_key, extract(create_table_query, ' ORDER BY .* TTL (.*) SETTINGS') FROM system.tables WHERE database = currentDatabase() AND name = '$table'"
    done
}

echo "-- the other replica follows"
for i in 1 2; do
    sql "CREATE TABLE t$i (k UInt64, d DateTime) ENGINE = SharedMergeTree('$path/t', '$i') ORDER BY k $settings"
done
sql "INSERT INTO t1 SELECT number, now() FROM numbers(3)"
sql "ALTER TABLE t1 ADD COLUMN a UInt64 DEFAULT k * 10, ADD COLUMN b String"
sql "INSERT INTO t2 (k, d, b) SELECT number, now(), 'new' FROM numbers(3, 3)"
sql "SELECT k, a, b FROM t1 ORDER BY k"
sql "ALTER TABLE t2 ADD COLUMN c UInt64, MODIFY ORDER BY (k, c)"
sql "ALTER TABLE t1 ADD INDEX i a TYPE minmax, ADD PROJECTION p (SELECT a, count() GROUP BY a), ADD CONSTRAINT positive CHECK k < 100"
sql "ALTER TABLE t2 MODIFY COLUMN b DEFAULT 'x', MODIFY TTL d + INTERVAL 1 YEAR"
sql "SELECT count(), sum(a) FROM t2"
show_structure t1 t2
sql "SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't2' AND creation = 'Explicit'"
sql "INSERT INTO t2 (k) VALUES (100)" | grep -o -m1 VIOLATED_CONSTRAINT

echo "-- a statement that has nothing to do adds no entry, and neither does a wrong one"
before=$(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/t/log'")
sql "ALTER TABLE t1 ADD COLUMN IF NOT EXISTS a UInt64"
error_of "ALTER TABLE t1 ADD COLUMN a UInt64"
error_of "ALTER TABLE t1 ADD COLUMN e UInt8, ADD COLUMN b UInt64"
[[ $(sql "SELECT count() FROM system.zookeeper WHERE path = '$path/t/log'") == "$before" ]] && echo "no entry"

echo "-- settings in the same statement stay on this server, comments of columns do not"
sql "ALTER TABLE t1 ADD COLUMN e UInt8 COMMENT 'the first one', COMMENT COLUMN e 'for all', MODIFY SETTING old_parts_lifetime = 77"
sql "SELECT table, comment FROM system.columns WHERE database = currentDatabase() AND name = 'e' AND startsWith(table, 't') ORDER BY table"
sql "SELECT name, extract(engine_full, 'old_parts_lifetime = ([0-9]*)') FROM system.tables WHERE database = currentDatabase() ORDER BY name"

echo "-- a replica that was detached meanwhile, and a new one"
sql "DETACH TABLE t2"
sql "ALTER TABLE t1 ADD COLUMN f UInt64 DEFAULT 5"
sql "INSERT INTO t1 (k, d) VALUES (50, now())"
sql "ATTACH TABLE t2"
sql "SELECT count(), sum(f) FROM t2"
error_of "CREATE TABLE t3 (k UInt64, d DateTime) ENGINE = SharedMergeTree('$path/t', '3') ORDER BY k $settings"
sql "ALTER TABLE t2 ADD COLUMN g UInt64 SETTINGS alter_sync = 2"
sql "SELECT count() FROM t1 WHERE g = 0"
# The definition on disk is written too, so the table can be attached without the log.
sql "DETACH TABLE t1; ATTACH TABLE t1"
show_structure t1 t2

echo "-- an insert that has begun before the ALTER"
function insert_and_alter()
{
    sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit"
    sql "INSERT INTO $1 $2" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-insert" &
    sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE"
    sql "$3"
    sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
    wait
    grep -oE -m1 'METADATA_MISMATCH' "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-insert" || echo "inserted"
    rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-insert"
}
sql "CREATE TABLE i1 (k UInt64, d DateTime) ENGINE = SharedMergeTree('$path/i', '1') ORDER BY k $settings"
sql "CREATE TABLE i2 (k UInt64, d DateTime) ENGINE = SharedMergeTree('$path/i', '2') ORDER BY k $settings"
insert_and_alter i1 "SELECT 1, now()" "ALTER TABLE i2 ADD COLUMN a UInt64 DEFAULT k + 1"
sql "SELECT k, a FROM i2 ORDER BY k"
# A part that was written with the old TTL would never get the new one. So these rows are written again, with the values that they have already.
insert_and_alter i1 "(k, d) SELECT 2, now()" "ALTER TABLE i2 MODIFY TTL d + INTERVAL 1 YEAR"
insert_and_alter i1 "(k, d) SELECT 3, now()" "ALTER TABLE i2 MODIFY COLUMN a UInt64 DEFAULT 7 TTL d + INTERVAL 1 YEAR"
sql "OPTIMIZE TABLE i1 FINAL"
sql "SELECT k, a FROM i2 ORDER BY k"

echo "-- two at the same time"
sql "SYSTEM ENABLE FAILPOINT smt_alter_pause_before_commit"
error_of "ALTER TABLE i1 ADD COLUMN x UInt64" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-alter" &
sql "SYSTEM WAIT FAILPOINT smt_alter_pause_before_commit PAUSE"
sql "ALTER TABLE i2 ADD COLUMN y UInt64"
sql "SYSTEM DISABLE FAILPOINT smt_alter_pause_before_commit"
wait
cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-alter"
rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-alter"
show_structure i1 i2

echo "-- on a replica that is behind, in a query that keeps no metadata"
for i in 1 2; do
    sql "CREATE TABLE b$i (k UInt64, v Int64, w Int64 ALIAS v + 1) ENGINE = SharedMergeTree('$path/b', '$i') ORDER BY k $settings"
done
# Every `ALTER` applies the log before its commit. So the first one has to pass that point before the log is stopped for both replicas. The second
# one waits for the log then, and has already seen the old structure.
sql "SYSTEM ENABLE FAILPOINT smt_alter_pause_before_commit"
sql "ALTER TABLE b1 ADD INDEX iw w TYPE minmax" &
sql "SYSTEM WAIT FAILPOINT smt_alter_pause_before_commit PAUSE"
sql "SYSTEM ENABLE FAILPOINT smt_updater_task_pause"
sql "SYSTEM DISABLE FAILPOINT smt_alter_pause_before_commit"
wait_for "SELECT count() = 1 FROM system.zookeeper WHERE path = '$path/b/log' AND value LIKE '%type: alter%'"
error_of "SET enable_shared_storage_snapshot_in_query = 0; ALTER TABLE b2 MODIFY COLUMN w ALIAS v + 2" &
wait_for "SELECT count() = 1 FROM system.processes WHERE current_database = currentDatabase() AND query LIKE 'ALTER TABLE b2 MODIFY%' AND elapsed > 1"
sql "SYSTEM DISABLE FAILPOINT smt_updater_task_pause"
wait

echo "-- every entry of an ALTER has the next version"
sql "SELECT groupArray(toUInt32(extract(value, 'metadata version: (\\d+)'))) FROM
    (SELECT value FROM system.zookeeper WHERE path = '$path/i/log' AND value LIKE '%type: alter%' ORDER BY name)"
sql "SELECT version FROM system.zookeeper WHERE path = '$path/i' AND name = 'metadata'"
sql "CHECK TABLE t2 SETTINGS check_query_single_value_result = 1"
sql "CHECK TABLE i2 SETTINGS check_query_single_value_result = 1"

# The tables stay. A merge or a mutation in the background would stop at the failpoint of a later test.
for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
