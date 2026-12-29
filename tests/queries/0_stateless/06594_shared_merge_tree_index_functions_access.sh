#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: uses failpoints

# Otherwise the output of a statement has log lines of the server.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A user who must not read a table does not wait for its parts in `mergeTreeIndex` and `mergeTreeAnalyzeIndexes`, and does not see the name of a
# part that cannot be opened.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

user="user_06594_$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 "${@:2}" -q "$1" 2>&1
}

function clean_up()
{
    sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
    sql "SYSTEM DISABLE FAILPOINT smt_open_part_pause"
    sql "DROP USER IF EXISTS $user"
}
trap clean_up EXIT

# The number of parts that each function shows, or the error.
function show()
{
    local call output
    for call in "mergeTreeIndex(currentDatabase(), r2)" "mergeTreeAnalyzeIndexes(currentDatabase(), r2)" "mergeTreeAnalyzeIndexesUUID('$uuid')"
    do
        output=$(sql "SELECT uniqExact(part_name) FROM $call SETTINGS max_execution_time = 60" "$@")
        echo "${call%%(*}: $(grep -oE '^[0-9]+$|\([A-Z_]{8,}\)' <<< "$output" | head -n 1), with the name of the part: $(grep -c "$name" <<< "$output")"
    done
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/t', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
uuid=$(sql "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'r2'")
sql "CREATE USER $user"
sql "GRANT SHOW TABLES ON $CLICKHOUSE_DATABASE.r2 TO $user"

sql "INSERT INTO r1 VALUES (1)"
sql "SELECT * FROM r2 SETTINGS select_sequential_consistency = 1"

sql "SYSTEM ENABLE FAILPOINT smt_open_part_pause"
sql "INSERT INTO r1 VALUES (2)"
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_open_part_pause PAUSE"
name=$(sql "SELECT max(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active")

echo "-- the second part is not open"
show --user "$user"

echo "-- it cannot be opened"
sql "SYSTEM ENABLE FAILPOINT smt_open_part_fail"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_pause"
show --user "$user"

echo "-- it is open, and the user may read the table"
sql "SYSTEM DISABLE FAILPOINT smt_open_part_fail"
sql "GRANT SELECT ON $CLICKHOUSE_DATABASE.r2 TO $user"
sql "SELECT count() FROM r2"
show --user "$user"
