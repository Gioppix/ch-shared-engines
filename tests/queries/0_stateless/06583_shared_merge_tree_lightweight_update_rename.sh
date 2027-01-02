#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column is renamed on another replica while a lightweight UPDATE of this column runs. Either the UPDATE fails and changes nothing, or its values
# are in the column with the new name, whatever has become of the mutation of the ALTER. If the column is dropped and another one gets its name, no
# value may get into the new one.

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_update_pause_before_block_number;
        SYSTEM DISABLE FAILPOINT smt_update_pause_after_block_number;
        SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit;
        SYSTEM DISABLE FAILPOINT smt_forget_done_mutations_early;
    "
}
trap disable_failpoints EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 -q "$1"
}

# With a condition, only those that are not done yet. A mutation is forgotten much later than it is done.
function wait_for_no_mutations()
{
    for _ in {1..600}; do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND ${2:-1}") == 0 ]] && return
        sleep 0.2
    done
    echo "timeout: mutations of $1"
}

sql "SYSTEM ENABLE FAILPOINT smt_forget_done_mutations_early"
number=0
for window in before_block_number after_block_number before_commit; do
    # No mutation goes past an update with a lower block number, so it can only be done and forgotten if the update has none yet.
    # After a merge, the part has the new name already, and the patch has the old one.
    for state in waiting $([[ $window == before_block_number ]] && echo forgotten) $([[ $window == before_commit ]] && echo merged) killed \
        $([[ $window == before_commit ]] && echo replaced); do
        number=$((number + 1))
        # Then no mutation runs, but `OPTIMIZE` does.
        is_paused=$([[ $state == forgotten ]] && echo 0 || echo 1)
        # Few calls with several statements, because each start of a client takes about a second on a busy machine.
        create=""
        for replica in 1 2; do
            create+="CREATE TABLE t${number}_$replica (k UInt64, a UInt64)
                ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t$number', '$replica') ORDER BY k
                SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, finished_mutations_to_keep = 0,
                    shared_merge_tree_disable_merges_and_mutations_assignment = $is_paused, max_bytes_to_merge_at_max_space_in_pool = 1;"
        done
        sql "$create
            INSERT INTO t${number}_1 SELECT number, 1 FROM numbers(10);
            SYSTEM ENABLE FAILPOINT smt_update_pause_$window"
        result=$(mktemp "$CLICKHOUSE_TMP/06583.XXXXXX")
        sql "UPDATE t${number}_1 SET a = 100 WHERE k < 5" > "$result" 2>&1 &
        update=$!
        timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_update_pause_$window PAUSE" || echo "timeout: update"

        # Without a mutation, a merge gives the part the new name, or takes the column away.
        column=b
        change="RENAME COLUMN a TO b"
        if [[ $state == replaced ]]; then
            column=a
            change="DROP COLUMN a"
        fi
        sql "ALTER TABLE t${number}_2 $change SETTINGS alter_sync = 0, mutations_sync = 0;
            $([[ $state == merged || $state == killed || $state == replaced ]] && echo "OPTIMIZE TABLE t${number}_2 FINAL;")
            $([[ $state == killed || $state == replaced ]] && echo "KILL MUTATION WHERE database = currentDatabase() AND table = 't${number}_2'
                SYNC FORMAT Null")"
        [[ $state == forgotten || $state == killed || $state == replaced ]] && wait_for_no_mutations "t${number}_2"
        [[ $state == replaced ]] && sql "ALTER TABLE t${number}_2 ADD COLUMN a UInt64 SETTINGS alter_sync = 0, mutations_sync = 0"

        sql "SYSTEM DISABLE FAILPOINT smt_update_pause_$window"
        if wait "$update"; then
            outcome="updated"
        else
            outcome=$(grep -o -m1 'METADATA_MISMATCH\|NO_SUCH_COLUMN_IN_TABLE\|UNKNOWN_IDENTIFIER' "$result" || cat "$result")
        fi
        rm "$result"

        before=$(sql "SYSTEM SYNC REPLICA t${number}_1; SELECT sum($column) FROM t${number}_1")
        sql "ALTER TABLE t${number}_1 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
            ALTER TABLE t${number}_2 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
            OPTIMIZE TABLE t${number}_2 FINAL"
        wait_for_no_mutations "t${number}_2" "NOT is_done"
        echo "$window $state: $outcome $before $(sql "SELECT sum($column) FROM t${number}_2; SYSTEM STOP MERGES t${number}_1; SYSTEM STOP MERGES t${number}_2")"
    done
done

# The `ALTER` drops another column. The UPDATE begins again with the new structure, and the client notices nothing.
for window in before_block_number after_block_number; do
    number=$((number + 1))
    create=""
    for replica in 1 2; do
        create+="CREATE TABLE t${number}_$replica (k UInt64, a UInt64, c UInt64)
            ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t$number', '$replica') ORDER BY k
            SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1,
                shared_merge_tree_disable_merges_and_mutations_assignment = 1;"
    done
    sql "$create
        INSERT INTO t${number}_1 SELECT number, 1, 1 FROM numbers(10);
        SYSTEM ENABLE FAILPOINT smt_update_pause_$window"
    sql "UPDATE t${number}_1 SET a = 100 WHERE k < 5" 2>&1 &
    update=$!
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_update_pause_$window PAUSE" || echo "timeout: update"
    sql "ALTER TABLE t${number}_2 DROP COLUMN c SETTINGS alter_sync = 0, mutations_sync = 0;
        SYSTEM DISABLE FAILPOINT smt_update_pause_$window"
    wait "$update" || echo "the update has failed"
    echo "$window, another column: $(sql "SYSTEM SYNC REPLICA t${number}_2; SELECT sum(a) FROM t${number}_2")"
done

# The `ALTER` adds a TTL over the column that the UPDATE writes. The statement would have been refused with this TTL. All rows but the last one have
# expired when nothing is updated.
for only_drop_parts in 0 1; do
    number=$((number + 1))
    create=""
    for replica in 1 2; do
        create+="CREATE TABLE t${number}_$replica (k UInt64, d DateTime('UTC'))
            ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t$number', '$replica') ORDER BY k PARTITION BY k = 10
            SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, merge_with_ttl_timeout = 0,
                shared_merge_tree_disable_merges_and_mutations_assignment = 1, ttl_only_drop_parts = $only_drop_parts;"
    done
    sql "$create
        INSERT INTO t${number}_1 SELECT number, if(number = 10, '2100-01-01 00:00:00', '2000-01-01 00:00:00') FROM numbers(11);
        SYSTEM ENABLE FAILPOINT smt_update_pause_before_commit"
    result=$(mktemp "$CLICKHOUSE_TMP/06583.XXXXXX")
    sql "UPDATE t${number}_1 SET d = '2100-01-01 00:00:00' WHERE k < 5" > "$result" 2>&1 &
    update=$!
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_update_pause_before_commit PAUSE" || echo "timeout: update"
    sql "ALTER TABLE t${number}_2 MODIFY TTL d + INTERVAL 1 DAY SETTINGS alter_sync = 0, mutations_sync = 0;
        SYSTEM DISABLE FAILPOINT smt_update_pause_before_commit"
    if wait "$update"; then
        outcome="updated"
    else
        outcome=$(grep -o -m1 'METADATA_MISMATCH' "$result" || cat "$result")
    fi
    rm "$result"
    sql "ALTER TABLE t${number}_1 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0;
        ALTER TABLE t${number}_2 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
    wait_for_no_mutations "t${number}_2" "NOT is_done"
    sql "OPTIMIZE TABLE t${number}_2 FINAL"
    echo "before_commit, a TTL, ttl_only_drop_parts = $only_drop_parts: $outcome, rows left:" \
        "$(sql "SELECT groupArray(k) FROM (SELECT k FROM t${number}_2 ORDER BY k); SYSTEM STOP MERGES t${number}_1; SYSTEM STOP MERGES t${number}_2")"
done
