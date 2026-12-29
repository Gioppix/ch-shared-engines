#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table functions that show the inside of parts wait for a part that this replica has not opened yet, like a `SELECT`. Before, they left it
# out without an error.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function clean_up()
{
    sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
    sql "SYSTEM DISABLE FAILPOINT smt_open_part_pause"
}
trap clean_up EXIT

# The number of parts that each function shows, or the error.
function show()
{
    local call
    # `mergeTreeAnalyzeIndexes` has always waited, but after it had taken its list of parts. It comes first, before another one opens the part.
    for call in "mergeTreeAnalyzeIndexes(currentDatabase(), r2)" "mergeTreeAnalyzeIndexes(currentDatabase(), r2, 1, $names)" \
        "mergeTreeIndex(currentDatabase(), r2, with_marks = true)" "mergeTreeTextIndex(currentDatabase(), r2, words)" \
        "mergeTreeCodecBlockCounts(currentDatabase(), r2)"
    do
        echo "${call/currentDatabase(), /}: $(sql "SELECT uniqExact(part_name) FROM $call $1" | grep -oE '^[0-9]+$|\([A-Z_]{8,}\)' | head -n 1)"
    done
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64, s String, INDEX words s TYPE text(tokenizer = splitByNonAlpha))
        ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done

sql "INSERT INTO r1 VALUES (1, 'one')"
sql "SELECT * FROM r2 SETTINGS select_sequential_consistency = 1"

sql "SYSTEM ENABLE FAILPOINT smt_open_part_pause"
sql "INSERT INTO r1 VALUES (2, 'two')"
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_open_part_pause PAUSE"

names=$(sql "SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active")

echo "-- the second part is not open: they wait until their time limit"
show "SETTINGS max_execution_time = 1"

echo "-- it cannot be opened"
sql "SYSTEM ENABLE FAILPOINT smt_open_part_fail"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_pause"
show

echo "-- it is open"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
show
