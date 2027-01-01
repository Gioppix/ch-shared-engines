#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: many statements for two kinds of storage

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `MOVE PARTITION TO TABLE` changes two tables in one transaction. At each moment all rows are in one of them, and never in both.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function expect()
{
    sql "$2" | grep -o -m1 "$1" || echo "no $1: $2"
}

failpoints="smt_move_partition_pause_after_copy smt_move_partition_pause_before_commit smt_keep_unknown_outcome
    smt_commit_partition_zk_fail_before_op smt_commit_partition_zk_fail_after_op"

function cleanup()
{
    for name in $failpoints; do sql "SYSTEM DISABLE FAILPOINT $name"; done > /dev/null
}
trap cleanup EXIT

# Two replicas of the source and two of the destination. Reads the objects themselves, not the filesystem cache.
function show()
{
    for table in s1 s2 d1 d2; do
        sql "SELECT '$table', p, count(), sum(k), sum(length(v)), uniqExact(_part) FROM ${storage}_$table GROUP BY p ORDER BY p SETTINGS enable_filesystem_cache = 0"
    done
}

function count_unresolved()
{
    sql "SELECT sum(unresolved_attempts) FROM system.shared_merge_tree_epochs WHERE database = currentDatabase()"
}

# The outcome stays unknown as long as the failpoint is enabled.
function lose()
{
    sql "SYSTEM ENABLE FAILPOINT smt_keep_unknown_outcome"
    sql "SYSTEM ENABLE FAILPOINT smt_commit_partition_zk_fail_$1_op"
    expect "UNKNOWN_STATUS_OF_TRANSACTION" "$2 SETTINGS keeper_max_retries = 0"
    echo "$(count_unresolved) unknown"
    sql "SYSTEM DISABLE FAILPOINT smt_keep_unknown_outcome"
    for _ in {1..600}; do
        [[ $(count_unresolved) == 0 ]] && break
        sleep 0.1
    done
    echo "$(count_unresolved) unknown"
    show
}

# Runs the statements $3 and following on other replicas while the move $2 waits at the failpoint $1.
function at()
{
    sql "SYSTEM ENABLE FAILPOINT $1"
    sql "$2" &
    sql "SYSTEM WAIT FAILPOINT $1 PAUSE"
    for query in "${@:3}"; do sql "$query"; done
    sql "SYSTEM DISABLE FAILPOINT $1"
    wait $!
    show
}

for storage in packed full; do
    echo "=== $storage"
    path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$storage"
    [[ $storage == packed ]] && min_bytes='1T' || min_bytes=0
    for table in s d; do
        for i in 1 2; do
            # The cleaner must not remove the entries that the test counts. Merges come only from `OPTIMIZE`.
            sql "CREATE TABLE ${storage}_$table$i (p UInt8, k UInt64, v String, PROJECTION c (SELECT p, count() GROUP BY p))
                ENGINE = SharedMergeTree('$path/$table', '$i') PARTITION BY p ORDER BY k
                SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '$min_bytes', min_rows_for_full_part_storage = 0,
                    cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
        done
    done
    move="ALTER TABLE ${storage}_s1 MOVE PARTITION 1 TO TABLE ${storage}_d1"

    echo "-- one entry in the log of each table"
    sql "INSERT INTO ${storage}_s1 SELECT 1, number, 'x' FROM numbers(100)"
    sql "INSERT INTO ${storage}_s2 SELECT 1, number + 100, 'x' FROM numbers(100)"
    sql "INSERT INTO ${storage}_s1 VALUES (2, 7, 'stays')"
    sql "INSERT INTO ${storage}_d1 VALUES (1, 1000, 'was here')"
    sql "$move"
    show
    for table in s d; do
        sql "SELECT '$table', extract(value, 'type: (move [a-z]+)'), countSubstrings(value, 'remove: '), countSubstrings(value, 'add: ')
            FROM system.zookeeper WHERE path = '$path/$table/log' AND value LIKE '%type: move%'"
    done
    sql "CHECK TABLE ${storage}_d2 SETTINGS check_query_single_value_result = 1"

    echo "-- the same rows can be inserted again"
    sql "INSERT INTO ${storage}_s2 SELECT 1, number, 'x' FROM numbers(100)"
    show

    echo "-- there and back"
    sql "ALTER TABLE ${storage}_d2 MOVE PARTITION 1 TO TABLE ${storage}_s2"
    show

    echo "-- a merge and an insert in the source while the parts are copied"
    at smt_move_partition_pause_after_copy "$move" "OPTIMIZE TABLE ${storage}_s2 PARTITION 1 SETTINGS optimize_throw_if_noop = 1" "INSERT INTO ${storage}_s2 VALUES (1, 5000, 'late')"

    echo "-- a drop in the destination just before the commit"
    sql "INSERT INTO ${storage}_s1 VALUES (1, 1, 'a'), (1, 2, 'b')"
    at smt_move_partition_pause_before_commit "$move" "ALTER TABLE ${storage}_d2 DROP PARTITION 1"

    echo "-- a merge in the source just before the commit"
    sql "INSERT INTO ${storage}_s1 VALUES (1, 3, 'c')"
    sql "INSERT INTO ${storage}_s1 VALUES (1, 4, 'd')"
    at smt_move_partition_pause_before_commit "$move" "OPTIMIZE TABLE ${storage}_s2 PARTITION 1 SETTINGS optimize_throw_if_noop = 1"

    sql "SELECT 'merges', count() FROM system.zookeeper WHERE path = '$path/s/log' AND value LIKE '%type: merge%'"

    echo "-- a drop in the source just before the commit"
    sql "INSERT INTO ${storage}_s1 VALUES (1, 5, 'e')"
    at smt_move_partition_pause_before_commit "$move" "ALTER TABLE ${storage}_s2 DROP PARTITION 1"

    echo "-- the request is lost"
    sql "INSERT INTO ${storage}_s1 VALUES (1, 6, 'f')"
    sql "INSERT INTO ${storage}_s1 VALUES (1, 7, 'g')"
    lose before "$move"
    echo "-- the reply is lost"
    lose after "$move"

    echo "-- moves in both directions at the same time"
    for _ in {1..3}; do
        sql "ALTER TABLE ${storage}_s2 MOVE PARTITION 1 TO TABLE ${storage}_d1" &
        sql "ALTER TABLE ${storage}_d2 MOVE PARTITION 1 TO TABLE ${storage}_s1" &
        wait
    done
    sql "SELECT count(), sum(k) FROM (SELECT * FROM ${storage}_s1 UNION ALL SELECT * FROM ${storage}_d1) WHERE p = 1"
    sql "SELECT count(), sum(k) FROM (SELECT * FROM ${storage}_s2 UNION ALL SELECT * FROM ${storage}_d2) WHERE p = 1"

    echo "-- refused, or nothing to do"
    expect "BAD_ARGUMENTS" "ALTER TABLE ${storage}_s1 MOVE PARTITION 2 TO TABLE ${storage}_s2"
    sql "CREATE TABLE ${storage}_other (p UInt8, k UInt64, v String, PROJECTION c (SELECT p, count() GROUP BY p)) ENGINE = MergeTree PARTITION BY p ORDER BY k"
    expect "NOT_IMPLEMENTED" "ALTER TABLE ${storage}_s1 MOVE PARTITION 2 TO TABLE ${storage}_other"
    expect "NOT_IMPLEMENTED" "ALTER TABLE ${storage}_s1 MOVE PARTITION 2 TO DISK 'default'"
    sql "CREATE TABLE ${storage}_wrong (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/wrong', '1') PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache'"
    expect "INCOMPATIBLE_COLUMNS" "ALTER TABLE ${storage}_s1 MOVE PARTITION 2 TO TABLE ${storage}_wrong"
    sql "CREATE TABLE ${storage}_recoverable (p UInt8, k UInt64, v String, PROJECTION c (SELECT p, count() GROUP BY p)) ENGINE = SharedMergeTree('$path/recoverable', '1')
        PARTITION BY p ORDER BY k SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 30"
    expect "NOT_IMPLEMENTED" "ALTER TABLE ${storage}_s1 MOVE PARTITION 2 TO TABLE ${storage}_recoverable"
    sql "ALTER TABLE ${storage}_s1 MOVE PARTITION 9 TO TABLE ${storage}_d1"
    sql "SELECT * FROM ${storage}_s2 WHERE p = 2"
done
