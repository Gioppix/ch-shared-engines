#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `ALTER` of a `SharedMergeTree` that has to rewrite parts. Its mutation is in the same entry of the log as the new structure.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"
out="$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE-out"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --alter_sync "${sync:-2}" --mutations_sync "${sync:-2}" -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_mutation_pause_before_commit smt_insert_pause_before_commit smt_alter_pause_before_commit; do
        sql "SYSTEM DISABLE FAILPOINT $name"
    done
    rm -f "$out"
}
trap disable_failpoints EXIT

function error_of()
{
    grep -oE -m1 'METADATA_MISMATCH|CANNOT_ASSIGN_ALTER|NOT_IMPLEMENTED|LOGICAL_ERROR|CORRUPTED_DATA' "$1" || echo "no error"
}

function create()
{
    for i in 1 2; do
        sql "CREATE TABLE $1$i ($2) ENGINE = SharedMergeTree('$path/$1', '$i') ORDER BY k SETTINGS storage_policy = 's3_cache', index_granularity = 10, $3"
    done
}

function show()
{
    for i in 1 2; do sql "SELECT '$1$i', $2 FROM $1$i"; done
}

function run()
{
    local t=$1
    echo "-- $t parts"
    create "$t" "k UInt64, a UInt64, b String, c UInt64, INDEX i a TYPE minmax GRANULARITY 1, PROJECTION p (SELECT a, sum(k) GROUP BY a)" "$2"
    sql "INSERT INTO ${t}1 SELECT number, number * 2, toString(number % 5), number FROM numbers(100)"
    sql "INSERT INTO ${t}2 SELECT number + 100, number * 2, toString(number % 5), number FROM numbers(100)"
    sql "ALTER TABLE ${t}1 RENAME COLUMN c TO d"
    show "$t" "count(), sum(a), uniqExact(b), sum(d)"
    sql "ALTER TABLE ${t}2 MODIFY COLUMN b UInt8"
    show "$t" "sum(b), toTypeName(any(b))"
    sql "ALTER TABLE ${t}1 CLEAR INDEX i"
    sql "ALTER TABLE ${t}1 DROP INDEX i, DROP PROJECTION p, DROP COLUMN a"
    sql "ALTER TABLE ${t}2 ADD COLUMN a UInt64 DEFAULT 7"
    show "$t" "sum(a), sum(b), sum(d)"
    sql "ALTER TABLE ${t}2 CLEAR COLUMN d"
    show "$t" "sum(a), sum(b), sum(d)"
    sql "OPTIMIZE TABLE ${t}1 FINAL"
    show "$t" "count(), sum(k), sum(a), sum(b), sum(d)"
    for i in 1 2; do sql "CHECK TABLE $t$i SETTINGS check_query_single_value_result = 1"; done
}

run packed "min_bytes_for_full_part_storage = 1000000000"
run full "min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"

echo "-- before the mutation has reached a part"
create read "k UInt64, a UInt64, b String, c UInt64" "min_bytes_for_wide_part = 0"
sql "INSERT INTO read1 SELECT number, number + 1, toString(number), 1 FROM numbers(10)"
sql "SYSTEM STOP MERGES read1; SYSTEM STOP MERGES read2"
sync=0 sql "ALTER TABLE read1 RENAME COLUMN a TO x, MODIFY COLUMN b UInt64, DROP COLUMN c"
sql "SYSTEM SYNC REPLICA read2"
show read "sum(x), sum(b)"
# The mutation would be executed with the structure of the second statement.
sql "ALTER TABLE read2 RENAME COLUMN x TO a SETTINGS lock_acquire_timeout = 1" > "$out"
error_of "$out"
sql "DETACH TABLE read2; ATTACH TABLE read2"
show read "sum(x), sum(b)"
sql "SYSTEM START MERGES read1; SYSTEM START MERGES read2"
sql "ALTER TABLE read2 RENAME COLUMN x TO a, ADD COLUMN c UInt64"
show read "sum(a), sum(b), sum(c)"
sql "ALTER TABLE read1 UPDATE a = a + 1 WHERE 1"
show read "sum(a), sum(b), sum(c)"

echo "-- an insert that has begun before"
# The new row has the key $1.
function insert_and_alter()
{
    local key=$1
    shift
    sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_before_commit"
    sql "INSERT INTO ins1 SELECT * REPLACE ($key AS k) FROM (SELECT * FROM ins1 WHERE k = 1)" > "$out" &
    sql "SYSTEM WAIT FAILPOINT smt_insert_pause_before_commit PAUSE"
    # They do not wait for their mutations, which cannot be done before the insert ends.
    for statement in "$@"; do sync=0 sql "$statement"; done
    sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_before_commit"
    wait
    error_of "$out"
}
create ins "k UInt64, a UInt64" "min_bytes_for_wide_part = 0"
sql "INSERT INTO ins1 VALUES (1, 10)"
insert_and_alter 2 "ALTER TABLE ins2 DROP COLUMN a" "ALTER TABLE ins2 ADD COLUMN a UInt64"
show ins "arraySort(groupArray((k, a)))"
insert_and_alter 3 "ALTER TABLE ins2 ADD COLUMN b UInt64 DEFAULT 5"
show ins "arraySort(groupArray((k, a, b)))"
insert_and_alter 4 "ALTER TABLE ins2 RENAME COLUMN b TO c" "ALTER TABLE ins2 RENAME COLUMN c TO b"
show ins "arraySort(groupArray((k, a, b)))"

echo "-- another statement commits first"
create race "k UInt64, a UInt64" "min_bytes_for_wide_part = 0"
sql "INSERT INTO race1 VALUES (1, 10)"
for statement in "ALTER TABLE race2 UPDATE a = a + 1 WHERE 1" "ALTER TABLE race2 ADD COLUMN other UInt64"; do
    sql "SYSTEM ENABLE FAILPOINT smt_mutation_pause_before_commit"
    sql "ALTER TABLE race1 MODIFY COLUMN a String" > "$out" &
    sql "SYSTEM WAIT FAILPOINT smt_mutation_pause_before_commit PAUSE"
    # As for the inserts above.
    sync=0 sql "$statement"
    sql "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"
    wait
    error_of "$out"
    show race "groupArray((k, a)), toTypeName(any(a))"
    sql "ALTER TABLE race1 MODIFY COLUMN a UInt64"
done

echo "-- an UPDATE that reads the column comes in between"
create upd "k UInt64, a UInt64, b UInt64, c UInt64 ALIAS k" "min_bytes_for_wide_part = 0"
sql "INSERT INTO upd1 VALUES (1, 10, 0)"
sql "SYSTEM STOP MERGES upd1; SYSTEM STOP MERGES upd2"
# $1 is the failpoint, $2 the ALTER, $3 the expression of the UPDATE.
function alter_and_update()
{
    sql "SYSTEM ENABLE FAILPOINT $1"
    sql "ALTER TABLE upd1 $2" > "$out" &
    sql "SYSTEM WAIT FAILPOINT $1 PAUSE"
    sync=0 sql "ALTER TABLE upd2 UPDATE b = $3 WHERE 1"
    sql "SYSTEM DISABLE FAILPOINT $1"
    wait
    grep -oE -m1 "Cannot [a-z]+ column [a-z] because it's affected by mutation with ID '[0-9]+'|CANNOT_ASSIGN_ALTER" "$out" || cat "$out"
}
# It waits for the UPDATE, which cannot go on here.
alter_and_update smt_mutation_pause_before_commit "RENAME COLUMN a TO x SETTINGS lock_acquire_timeout = 1" "a + 1"
# An `ALIAS` is in no part, so this ALTER has no mutation.
alter_and_update smt_alter_pause_before_commit "DROP COLUMN c" "b + c"
sql "SYSTEM START MERGES upd1; SYSTEM START MERGES upd2"
sql "ALTER TABLE upd1 UPDATE b = b + 1 WHERE 1"
show upd "k, a, b, c"

echo "-- a type that needs no rewrite, with an index over the column"
create types "k UInt64, n UInt64, v Variant(UInt64, String), INDEX in n TYPE minmax GRANULARITY 1, INDEX iv v TYPE set(0) GRANULARITY 1" "min_bytes_for_wide_part = 0"
sql "INSERT INTO types1 SELECT number, number, number FROM numbers(100)"
sql "ALTER TABLE types1 MODIFY COLUMN n Nullable(UInt64)"
sql "ALTER TABLE types2 MODIFY COLUMN v Variant(UInt64, String, Date)"
show types "countIf(n = 55), countIf(v.UInt64 = 55)"
for i in 1 2; do
    sql "SELECT k FROM types$i WHERE n = 55"
    sql "SELECT count() FROM types$i WHERE n IS NULL"
    sql "SELECT k FROM types$i WHERE v = 55::UInt64::Variant(UInt64, String, Date)"
done

# The tables stay. A merge or a mutation in the background would stop at the failpoint of a later test.
for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
