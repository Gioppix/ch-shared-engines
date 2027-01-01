#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part that leaves its table, or is copied, would never get a mutation that was accepted for it, and the mutation would count as done. So these
# statements are refused until it has reached the part.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 --alter_sync 0 --mutations_sync 0 \
        --lightweight_deletes_sync 0 --ignore-error -q "$1" 2>&1
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_pause_before_commit; SYSTEM DISABLE FAILPOINT smt_move_partition_pause_before_commit;
    SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_commit; SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_parts"' EXIT

# Each table gets one part with 10 rows in each of 5 partitions, and another table for the copies. The mutations of the first one wait.
function create()
{
    local columns="(p UInt8, k UInt64, v UInt64, c UInt64 DEFAULT 7, m UInt64 MATERIALIZED v, INDEX i v TYPE minmax) ENGINE ="
    local rest="PARTITION BY p ORDER BY k SETTINGS shared_merge_tree_recovery_period_seconds = 0, storage_policy ="
    sql "CREATE TABLE $1 $columns ${2:-SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1')} $rest '${3:-s3_cache}';
        CREATE TABLE $1_copy $columns SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1_copy', '1') $rest 's3_cache';
        INSERT INTO $1 (p, k, v, c) SELECT 1 + number % 5, number, 1, 1 FROM numbers(50);
        SYSTEM STOP MERGES $1"
}

# How many statements were refused, and why. Each one has a partition of its own.
function count_errors() { grep -oE '\([A-Z_]{8,}\)' | sort | uniq -c | sed 's/^ *//' | grep . || echo "none refused"; }
function copy() { sql "ALTER TABLE $1_copy REPLACE PARTITION 4 FROM $1; ALTER TABLE $1_copy ATTACH PARTITION 5 FROM $1" | count_errors; }
function leave()
{
    local part partitions=(1 2 3 4 5)
    # All of them in the same partition.
    [[ -n ${2:-} ]] && partitions=("$2" "$2" "$2" "$2" "$2")
    part=$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active AND partition = '${partitions[1]}'")
    sql "ALTER TABLE $1 DETACH PARTITION ${partitions[0]}; ALTER TABLE $1 DETACH PART '$part'; ALTER TABLE $1 MOVE PARTITION ${partitions[2]} TO TABLE $1_copy;
        ALTER TABLE $1_copy REPLACE PARTITION ${partitions[3]} FROM $1; ALTER TABLE $1_copy ATTACH PARTITION ${partitions[4]} FROM $1" | count_errors
}

function wait_for_mutations()
{
    sql "SYSTEM START MERGES $1"
    for _ in {1..600}; do
        [[ $(sql "SELECT countIf(NOT is_done) FROM system.mutations WHERE database = currentDatabase() AND table = '$1'") == 0 ]] && return
        sleep 0.1
    done
    echo "the mutations of $1 are not done"
}

echo "-- waiting, then done"
number=0
for change in "ALTER TABLE t UPDATE v = 2 WHERE 1" "ALTER TABLE t DELETE WHERE k < 25" "DELETE FROM t WHERE k < 25" "ALTER TABLE t MATERIALIZE COLUMN m" \
    "ALTER TABLE t CLEAR COLUMN c IN PARTITION 1"; do
    number=$((number + 1))
    create "t$number"
    sql "${change/ t / t$number }"
    partition=$(echo "$change" | grep -oP "IN PARTITION \K.*")
    echo "$(echo "$change" | grep -oE "UPDATE|DELETE FROM|DELETE|MATERIALIZE COLUMN|CLEAR COLUMN" | head -n 1): $(leave "t$number" "$partition")"
    wait_for_mutations "t$number"
    echo "done: $(leave "t$number")"
    sql "ALTER TABLE t$number ATTACH PARTITION 1; ALTER TABLE t$number ATTACH PARTITION 2;
        SELECT p, count(), sum(v), sum(c) FROM (SELECT p, v, c FROM t$number WHERE p < 4 UNION ALL SELECT p, v, c FROM t${number}_copy) GROUP BY p ORDER BY p FORMAT CSV"
done

echo "-- commands that only build something"
create optional
sql "ALTER TABLE optional MATERIALIZE INDEX i"
leave optional

echo "-- given up"
create killed
sql "ALTER TABLE killed UPDATE v = 2 WHERE 1; ALTER TABLE killed UPDATE v = 3 WHERE 1"
sql "ALTER TABLE killed DETACH PARTITION 1" | grep -oE "[0-9]+, the oldest one is [0-9]+ \([^)]*\)" | head -n 1
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'killed' FORMAT Null"
leave killed

echo "-- of another partition"
create other
sql "ALTER TABLE other UPDATE v = 2 IN PARTITION 1 WHERE 1"
leave other

echo "-- only in the last of all partitions"
create last
sql "ALTER TABLE last UPDATE v = 2 IN PARTITION 5 WHERE 1"
sql "ALTER TABLE last DETACH PARTITION ALL" | count_errors
sql "SELECT count() FROM last; SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'last'"

echo "-- of an ALTER: a whole partition could not be attached again, but a part whose mutation cannot be done has to go"
create altered
sql "ALTER TABLE altered MODIFY COLUMN c String"
sql "ALTER TABLE altered DETACH PARTITION 1" | count_errors
sql "ALTER TABLE altered DETACH PART '$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'altered' AND active AND partition = '2'")'" | count_errors

# The mutation comes before the statement takes the parts, and fails for one of them each time. So the others have it already. The message of the
# refused statement also names the error of the mutation, so there are two.
function half()
{
    sql "SYSTEM START MERGES $1; SYSTEM ENABLE FAILPOINT smt_replace_partition_pause_before_parts"
    sql "ALTER TABLE $1_copy ATTACH PARTITION ALL FROM $1" | count_errors &
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_replace_partition_pause_before_parts PAUSE"
    sql "ALTER TABLE $1 UPDATE v = 2 + throwIf(k = 0) WHERE 1"
    for _ in {1..600}; do
        [[ $(sql "SELECT parts_to_do = 1 AND latest_fail_reason != '' FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done") == 1 ]] && break
        sleep 0.1
    done
    sql "SYSTEM DISABLE FAILPOINT smt_replace_partition_pause_before_parts"
    wait
    sql "SELECT p, sum(v) FROM $1_copy GROUP BY p ORDER BY p FORMAT CSV; KILL MUTATION WHERE database = currentDatabase() AND table = '$1' FORMAT Null"
}

echo "-- some parts have it already"
create half
half half
create half_plain "MergeTree" default
half half_plain

echo "-- from tables of other engines"
create plain "MergeTree" default
create replicated "ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/replicated', '1')" default
for table in plain replicated; do
    sql "ALTER TABLE $table MATERIALIZE INDEX i"
    echo "$table: $(copy $table)"
    sql "ALTER TABLE $table UPDATE v = 2 WHERE 1"
    # A replica learns from its queue about it.
    for _ in {1..600}; do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$table' AND command LIKE '%UPDATE%'") == 1 ]] && break
        sleep 0.1
    done
    echo "$table: $(copy $table)"
    wait_for_mutations "$table"
    echo "$table: $(copy $table)"
    sql "SELECT p, count(), sum(v) FROM ${table}_copy GROUP BY p ORDER BY p FORMAT CSV"
done

# The statement stops at the failpoint after it has looked at the mutations.
function race()
{
    sql "SYSTEM ENABLE FAILPOINT $1"
    sql "$2" | count_errors &
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $1 PAUSE"
    sql "$3"
    sql "SYSTEM DISABLE FAILPOINT $1"
    wait
}

echo "-- accepted between the look and the commit"
create race
race smt_drop_partition_pause_before_commit "ALTER TABLE race DETACH PARTITION 1" "ALTER TABLE race UPDATE v = 2 IN PARTITION 1 WHERE 1"
race smt_move_partition_pause_before_commit "ALTER TABLE race MOVE PARTITION 3 TO TABLE race_copy" "ALTER TABLE race UPDATE v = 2 IN PARTITION 3 WHERE 1"
# Not for this partition.
race smt_drop_partition_pause_before_commit "ALTER TABLE race DETACH PARTITION 2" "ALTER TABLE race UPDATE v = 2 IN PARTITION 1 WHERE 1"
# A copy is the state of the source when its parts were taken.
race smt_replace_partition_pause_before_commit "ALTER TABLE race_copy REPLACE PARTITION 4 FROM race" "ALTER TABLE race UPDATE v = 2 IN PARTITION 4 WHERE 1"
wait_for_mutations race
sql "SELECT p, sum(v) FROM race GROUP BY p ORDER BY p FORMAT CSV; SELECT p, sum(v) FROM race_copy GROUP BY p ORDER BY p FORMAT CSV"

sql "DROP TABLE plain SYNC; DROP TABLE half_plain SYNC; DROP TABLE replicated SYNC; SYSTEM START MERGES last;
    SYSTEM START MERGES altered; SYSTEM START MERGES optional; SYSTEM START MERGES killed; SYSTEM START MERGES other"
