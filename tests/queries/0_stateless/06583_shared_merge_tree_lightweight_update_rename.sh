#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column is renamed on another replica while a lightweight UPDATE of this column runs. Either the UPDATE fails and changes nothing, or its values
# are in the column with the new name, whatever has become of the mutation of the ALTER.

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

# The mutation has nothing to do any more, but it can still be there.
function wait_for_all_parts()
{
    for _ in {1..300}; do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND parts_to_do != 0") == 0 ]] && return
        sleep 0.2
    done
    echo "timeout: parts of $1"
}

function wait_for_no_mutations()
{
    for _ in {1..300}; do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1'") == 0 ]] && return
        sleep 0.2
    done
    echo "timeout: mutations of $1"
}

sql "SYSTEM ENABLE FAILPOINT smt_forget_done_mutations_early"
number=0
for window in before_block_number after_block_number before_commit; do
    # The mutation is not forgotten as long as an update has a lower block number.
    after=$([[ $window == before_block_number ]] && echo forgotten || echo applied)
    for state in waiting "$after" killed; do
        number=$((number + 1))
        # Then no mutation runs, but `OPTIMIZE` does.
        is_paused=$([[ $state == "$after" ]] && echo 0 || echo 1)
        for replica in 1 2; do
            sql "CREATE TABLE t${number}_$replica (k UInt64, a UInt64)
                ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t$number', '$replica') ORDER BY k
                SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, finished_mutations_to_keep = 0,
                    shared_merge_tree_disable_merges_and_mutations_assignment = $is_paused, max_bytes_to_merge_at_max_space_in_pool = 1"
        done
        sql "INSERT INTO t${number}_1 SELECT number, 1 FROM numbers(10)"

        sql "SYSTEM ENABLE FAILPOINT smt_update_pause_$window"
        result=$(mktemp "$CLICKHOUSE_TMP/06583.XXXXXX")
        sql "UPDATE t${number}_1 SET a = 100 WHERE k < 5" > "$result" 2>&1 &
        update=$!
        timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_update_pause_$window PAUSE" || echo "timeout: update"

        sql "ALTER TABLE t${number}_2 RENAME COLUMN a TO b SETTINGS alter_sync = 0, mutations_sync = 0"
        if [[ $state == killed ]]; then
            # Without a mutation, a merge gives the part the new name.
            sql "OPTIMIZE TABLE t${number}_2 FINAL"
            sql "KILL MUTATION WHERE database = currentDatabase() AND table = 't${number}_2' SYNC FORMAT Null"
        fi
        [[ $state == applied ]] && wait_for_all_parts "t${number}_2"
        [[ $state == forgotten || $state == killed ]] && wait_for_no_mutations "t${number}_2"

        sql "SYSTEM DISABLE FAILPOINT smt_update_pause_$window"
        if wait "$update"; then
            outcome="updated"
        else
            outcome=$(grep -o -m1 'METADATA_MISMATCH\|NO_SUCH_COLUMN_IN_TABLE\|UNKNOWN_IDENTIFIER' "$result" || cat "$result")
        fi
        rm "$result"

        sql "SYSTEM SYNC REPLICA t${number}_1"
        before=$(sql "SELECT sum(b) FROM t${number}_1")
        for replica in 1 2; do sql "ALTER TABLE t${number}_$replica MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"; done
        sql "OPTIMIZE TABLE t${number}_2 FINAL"
        wait_for_no_mutations "t${number}_2"
        echo "$window $state: $outcome $before $(sql "SELECT sum(b) FROM t${number}_2")"
        for replica in 1 2; do sql "SYSTEM STOP MERGES t${number}_$replica"; done
    done
done
