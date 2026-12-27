#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A merge must not apply a TTL to parts that a mutation has not reached yet, if the order of the two matters. The result has to be the same as
# if the mutation had been done at once. The tables are not dropped at the end: the merge gate compares them with the object storage.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --mutations_sync 0 --alter_sync 2 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        [[ -n $2 ]] && sql "$2" > /dev/null
        sleep 0.1
    done
    echo "timeout: $1"
}

# The table $1 with the TTL $2 of the column `v` and the TTL $3 of the table. The time `d` of all rows is over. An earlier mutation cannot be
# done, so the mutation $4 waits while the two parts are merged. Then the earlier one is killed.
function check()
{
    local mutations="FROM system.mutations WHERE database = currentDatabase() AND table = '$1'"
    sql "CREATE TABLE $1 (k UInt64, d DateTime, v UInt64 $2, x UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '1') ORDER BY k $3
            SETTINGS storage_policy = 's3_cache', merge_with_ttl_timeout = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1;
        INSERT INTO $1 SELECT 1, '2020-01-01 00:00:00', number, 0 FROM numbers(8);
        INSERT INTO $1 SELECT 1, '2020-01-01 00:00:00', number, 0 FROM numbers(8);
        ALTER TABLE $1 UPDATE x = throwIf(k = 1) WHERE 1;
        ALTER TABLE $1 $4;
        ALTER TABLE $1 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;"
    # An `OPTIMIZE` is refused while one of the parts is in a mutation.
    wait_for "SELECT count() < 2 FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active" "OPTIMIZE TABLE $1 FINAL"
    # A mutation is done if there is no part left.
    sql "SELECT '$1:', if((SELECT countIf(NOT is_done) $mutations) = 2 OR (SELECT count() FROM $1) = 0, 'merged before the mutations', 'the mutations were faster')"
    sql "KILL MUTATION WHERE database = currentDatabase() AND table = '$1' AND command LIKE '%throwIf%' FORMAT Null"
    wait_for "SELECT countIf(NOT is_done) = 0 $mutations"
    sql "$5"
}

later="'2100-01-01 00:00:00'"
check rows "" "TTL d + INTERVAL 1 DAY" "UPDATE d = $later WHERE 1" "SELECT count() FROM rows"
check rows_where "" "TTL d + INTERVAL 1 DAY DELETE WHERE v = 5" "UPDATE v = 6 WHERE v = 5" "SELECT count(), sum(v) FROM rows_where"
check column_delete "TTL d + INTERVAL 1 DAY" "" "DELETE WHERE v = 5" "SELECT count() FROM column_delete"
check column_read "TTL d + INTERVAL 1 DAY" "" "UPDATE x = v WHERE 1" "SELECT count(), sum(x) FROM column_read"
check group_by "" "TTL d + INTERVAL 1 DAY GROUP BY k SET v = sum(v)" "DELETE WHERE v = 5" "OPTIMIZE TABLE group_by FINAL; SELECT count(), sum(v) FROM group_by"

# The mutation is killed. Then the rows expire as if it had never been there.
check killed "" "TTL d + INTERVAL 1 DAY" "UPDATE d = if(throwIf(k = 1), d, $later) WHERE 1" ""
wait_for "SELECT count() = 0 FROM killed"
sql "SELECT count() FROM killed"

# A mutation that writes something else does not hold back the TTL.
check other "" "TTL d + INTERVAL 1 DAY" "UPDATE x = throwIf(k = 1) WHERE v = 5" "SELECT count() FROM other"

# A value that is written after the TTL has cleared the column expires too.
sql "CREATE TABLE cleared (k UInt64, d DateTime, v UInt64 TTL d + INTERVAL 1 DAY) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/cleared', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache';
    INSERT INTO cleared VALUES (1, '2020-01-01 00:00:00', 1), (2, $later, 2);
    OPTIMIZE TABLE cleared FINAL;
    SELECT 'cleared', k, v FROM cleared ORDER BY k;
    ALTER TABLE cleared UPDATE v = 7 WHERE 1 SETTINGS mutations_sync = 2;
    OPTIMIZE TABLE cleared FINAL;
    SELECT 'cleared', k, v FROM cleared ORDER BY k;"

for table in $(sql "SELECT name FROM system.tables WHERE database = currentDatabase()"); do sql "SYSTEM STOP MERGES $table"; done
