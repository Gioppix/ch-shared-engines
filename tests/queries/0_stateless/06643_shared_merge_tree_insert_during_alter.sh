#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table is altered while an insert runs. Each table gets the same rows twice: "before" the ALTER, and "during" it, in an insert that has
# to wait before its commit. Afterwards they are equal, because the insert does to its rows what the mutation does to the older parts.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
out="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME-out"
pause=smt_insert_pause_before_commit

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --alter_sync 2 --mutations_sync 2 --materialize_ttl_after_modify 1 --asterisk_include_materialized_columns 1 "${@:2}" -q "$1" 2>&1
}

trap 'sql "SYSTEM DISABLE FAILPOINT $pause"; rm -f "$out"' EXIT

# A replica for the inserts and one for the statements.
function create()
{
    local queries=""
    for i in 1 2; do
        queries+="CREATE TABLE $1$i (who String, $2) ENGINE = SharedMergeTree('$path/$1', '$i') ORDER BY (who, k) $3 SETTINGS storage_policy = 's3_cache';"
    done
    sql "$queries"
}

function error_of()
{
    grep -oE "\([A-Z_]{4,}\)" "$out" | tail -n 1
}

function show()
{
    local queries=""
    for i in 1 2; do
        queries+="SELECT who, groupArray(tuple(* EXCEPT who)) FROM (SELECT * FROM $1$i ORDER BY ALL) GROUP BY who ORDER BY who; OPTIMIZE TABLE $1$i FINAL;"
    done
    sql "$queries"
}

# The query $2 inserts into the first replica of the table $1. The other statements are executed on the second one before the commit.
function insert_during()
{
    local table=$1 insert=$2 queries=""
    shift 2
    for statement in "$@"; do queries+="ALTER TABLE ${table}2 $statement;"; done
    sql "SYSTEM ENABLE FAILPOINT $pause"
    sql "INSERT INTO ${table}1 $insert" "${options[@]}" > "$out" &
    sql "SYSTEM WAIT FAILPOINT $pause PAUSE; $queries SYSTEM DISABLE FAILPOINT $pause"
    wait
    error_of
}

options=()
no_wait=(--async_insert 1 --wait_for_async_insert 0)

function run()
{
    local table=$1 columns=$2 values=$3
    shift 3
    echo "-- $*"
    create "$table" "$columns"
    sql "INSERT INTO ${table}1 VALUES ${values//WHO/before}"
    insert_during "$table" "VALUES ${values//WHO/during}" "$@"
    # If the client has not waited. With a limit, because the rows never come if they are lost.
    for _ in {1..60}; do
        [[ ${#options[@]} == 0 || $(sql "SELECT count() FROM ${table}1 WHERE who = 'during'") == 2 ]] && break
        sleep 0.5
    done
    show "$table"
}

run drop "k UInt64, a UInt64, b String" "('WHO', 1, 10, 'x'), ('WHO', 2, 20, 'y')" "DROP COLUMN a"
echo "-- asynchronous, and no client waits for the error"
options=("${no_wait[@]}")
run nowait "k UInt64, a UInt64, b String" "('WHO', 1, 10, 'x'), ('WHO', 2, 20, 'y')" "DROP COLUMN a"
options=()
run again "k UInt64, a UInt64, b String" "('WHO', 1, 10, 'x'), ('WHO', 2, 20, 'y')" "DROP COLUMN a" "ADD COLUMN a String DEFAULT concat(b, '!') AFTER k"
run rename "k UInt64, a UInt64, b String" "('WHO', 1, 10, 'x'), ('WHO', 2, 20, 'y')" "RENAME COLUMN a TO x" "ADD COLUMN a UInt8 DEFAULT 7" "RENAME COLUMN b TO c" "ADD COLUMN b UInt64 DEFAULT x + 1"
run type "k UInt64, a String, n Nullable(UInt64), e Enum('x' = 1)" "('WHO', 1, '10', NULL, 'x'), ('WHO', 2, '20', 2, 'x')" \
    "MODIFY COLUMN a UInt64, MODIFY COLUMN n UInt64 DEFAULT 100" "MODIFY COLUMN a UInt8, RENAME COLUMN n TO m" "MODIFY COLUMN e Enum('x' = 1, 'y' = 2)"
run modifier "k UInt64, a Nullable(String)" "('WHO', 1, '10'), ('WHO', 2, NULL)" "MODIFY COLUMN a UInt64 NULL DEFAULT 7"
run nested "k UInt64, n Nested(x UInt64, y String), t Tuple(x UInt8, y UInt8), INDEX i t.x TYPE minmax" "('WHO', 1, [1], ['a'], (3, 4)), ('WHO', 2, [], [], (5, 6))" \
    "RENAME COLUMN n.y TO n.z, DROP COLUMN n.x, DROP INDEX i" "RENAME COLUMN t TO u" "ADD COLUMN \`t.x\` UInt8 DEFAULT 9"
run clear "k UInt64, a UInt64, m UInt64 MATERIALIZED a * 2, n String MATERIALIZED concat('m', toString(m))" "('WHO', 1, 10), ('WHO', 2, 20)" "CLEAR COLUMN a"
run key "k UInt64, a UInt64" "('WHO', 1, 10), ('WHO', 2, 20)" "ADD COLUMN l UInt64, MODIFY ORDER BY (who, k, l)" "DROP COLUMN a"

echo "-- all columns are new"
for i in 1 2; do sql "CREATE TABLE new$i (a UInt64) ENGINE = SharedMergeTree('$path/new', '$i') ORDER BY () SETTINGS storage_policy = 's3_cache'"; done
insert_during new "VALUES (1), (2)" "ADD COLUMN b UInt64 DEFAULT 5" "DROP COLUMN a"
sql "SELECT * FROM new2"

echo "-- the old TTL deletes nothing any more, and the new one does"
rows="('WHO', 1, '2100-01-01', now() + INTERVAL 10 YEAR), ('WHO', 2, '2001-01-01', now() + INTERVAL 10 YEAR), ('WHO', 3, '2100-01-01', '2001-01-01')"
create ttl "k UInt64, old DateTime, new DateTime" "TTL old"
sql "SYSTEM STOP TTL MERGES ttl1; SYSTEM STOP TTL MERGES ttl2"
insert_during ttl "VALUES ${rows//WHO/during}" "MODIFY TTL new"
sql "SYSTEM START TTL MERGES ttl1; SYSTEM START TTL MERGES ttl2; OPTIMIZE TABLE ttl1 FINAL; SELECT who, k FROM ttl2 ORDER BY ALL"

echo "-- an insert of several blocks, the first one is committed before"
create blocks "k UInt64, a UInt64" ""
sql "SYSTEM ENABLE FAILPOINT $pause"
sql "INSERT INTO blocks1 SELECT 'during', number, number * 10 FROM numbers(4)" --max_block_size 1 --min_insert_block_size_rows 0 --min_insert_block_size_bytes 0 \
    --max_threads 1 --max_insert_threads 1 --max_insert_delayed_streams_for_parallel_write 0 > "$out" &
sql "SYSTEM WAIT FAILPOINT $pause PAUSE"
sql "SYSTEM NOTIFY FAILPOINT $pause"
sql "SYSTEM WAIT FAILPOINT $pause PAUSE"
sql "ALTER TABLE blocks2 RENAME COLUMN a TO x"
sql "SYSTEM DISABLE FAILPOINT $pause"
wait
error_of
sql "SELECT * FROM blocks2 ORDER BY ALL"

echo "-- one flush of three inserts: one is in the table already, and one is added by another client after the ALTER"
create flush "k UInt64, a UInt64" ""
function insert_with_token()
{
    sql "INSERT INTO flush$1 VALUES ('during', $2)" --async_insert 1 --wait_for_async_insert 1 --async_insert_deduplicate 1 --insert_deduplication_token "$3" \
        --async_insert_use_adaptive_busy_timeout 0 --async_insert_busy_timeout_max_ms "$4"
}
insert_with_token 1 "1, 10" one 1
sql "SYSTEM ENABLE FAILPOINT $pause"
insert_with_token 1 "1, 10" one 5000 &
insert_with_token 1 "2, 20" two 5000 &
insert_with_token 1 "3, 30" three 5000 &
sql "SYSTEM WAIT FAILPOINT $pause PAUSE"
sql "ALTER TABLE flush2 RENAME COLUMN a TO x"
sql "SYSTEM NOTIFY FAILPOINT $pause"
# For its second commit. If it has ended with an error instead, nobody else comes to the failpoint.
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $pause PAUSE"
# The failpoint is for all inserts of the server, so this one commits at the same time as the other one, or after it.
insert_with_token 2 "2, 20" two 1 &
sql "SYSTEM DISABLE FAILPOINT $pause"
wait
sql "SELECT * FROM flush2 ORDER BY ALL"

echo "-- a client repeats its insert, and a view gets the rows once"
create source "k UInt64, a UInt64, b UInt64" ""
create target "k UInt64, c UInt64" ""
sql "CREATE MATERIALIZED VIEW view TO target1 AS SELECT who, k, a + 1 AS c FROM source1"
options=(--insert_deduplicate 1 --deduplicate_insert enable --insert_deduplication_token token --deduplicate_blocks_in_dependent_materialized_views 1)
insert_during source "(who, k, a) VALUES ('during', 1, 10)" "DROP COLUMN b"
sql "INSERT INTO source1 (who, k, a) VALUES ('during', 1, 10)" "${options[@]}"
sql "SELECT * FROM source2"
sql "SELECT * FROM target2"

echo "-- it ends with an error if a value does not fit, or if nobody knows what the ALTER has done. Nothing is inserted"
options=()
create error "k UInt64, a String, b String" ""
insert_during error "VALUES ('during', 1, 'no number', '')" "MODIFY COLUMN a UInt64"
insert_during error "VALUES ('during', 1, 1, '')" "DROP COLUMN a" "ADD COLUMN a UInt64, DROP COLUMN b"
# The same, but with the mutation forgotten before the insert goes on.
function forget()
{
    sql "SYSTEM ENABLE FAILPOINT $pause"
    sql "INSERT INTO error1 VALUES ('during', 2, 3)" > "$out" &
    sql "SYSTEM WAIT FAILPOINT $pause PAUSE"
    sql "ALTER TABLE error2 DROP COLUMN a"
    sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'error2' AND command LIKE '%DROP COLUMN a%' FORMAT Null"
    sql "ALTER TABLE error2 ADD COLUMN a UInt64"
    sql "SYSTEM DISABLE FAILPOINT $pause"
    wait
    error_of
}
forget
sql "SELECT * FROM error1 ORDER BY ALL"

# The tables stay. A merge or a mutation in the background would stop at the failpoint of a later test.
queries=$(sql "SELECT 'CHECK TABLE ' || name || ' SETTINGS check_query_single_value_result = 1; SYSTEM STOP MERGES ' || name || ';'
    FROM system.tables WHERE database = currentDatabase() AND engine = 'SharedMergeTree'")
sql "$queries" | sed '/^1$/d'
