#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables failpoints of the server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# While the parts of an insert of another server are being loaded into the filesystem cache, queries see the table as it was before that
# insert. They never see a state that did not exist, and whoever may expect the insert sees it at once. Here the loading of one part is
# stopped, and the longest delay is so long that the test would not end if a query waited for it.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_load_new_part_pause; SYSTEM DISABLE FAILPOINT smt_load_new_part_fail"
}
trap disable_failpoints EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --enable_filesystem_cache_on_write_operations 0 \
        --optimize_throw_if_noop 1 --enable_parallel_replicas 0 --max_block_size 65536 --max_insert_block_size 65536 -q "$1"
}

# With a name, the longest delay, and optionally a TTL for the table and for the column `s`
function create()
{
    for replica in 1 2; do
        echo "CREATE TABLE ${1}_$replica (p UInt8, k UInt64, s String $4) ENGINE = SharedMergeTree('$path/$1', '$replica') PARTITION BY p ORDER BY k $3
            SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
                shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_max_bytes_of_new_part_to_load = 4194304,
                shared_merge_tree_max_loading_delay_ms = $2;"
    done
}

# Rows of the partition with the number, 1000 for each number
function insert()
{
    echo "INSERT INTO $1 SELECT $2, number, hex(sipHash128(number, $2)) FROM numbers(1000)"
}

# The number of rows by the metadata and by reading them, and the partitions
function show()
{
    sql "SELECT '$2', (SELECT count() FROM $1), count(), arraySort(groupUniqArray(p)) FROM $1 WHERE length(s) = 32"
}

# Until the second replica has applied the log up to this number of parts
function wait_for_parts()
{
    for _ in {1..600}; do
        [[ $(sql "SELECT count() FROM system.virtual_parts WHERE database = currentDatabase() AND table = '$1' AND rows > 0") == "$2" ]] && return
        sleep 0.1
    done
    echo "$1 does not have $2 parts"
}

function wait_for_rows()
{
    for _ in {1..600}; do
        [[ $(sql "SELECT count() FROM $1 WHERE length(s) = 32") == "$2" ]] && return
        sleep 0.1
    done
    echo "$1 does not have $2 rows"
}

# A new table with the partition 1, which everybody sees. Then an insert whose first part is not loaded. The rest is for `create`.
function start()
{
    echo "-- $2"
    sql "$(create "$1" 600000 "$4" "$5") $(insert "${1}_1" 1); SYSTEM SYNC REPLICA ${1}_2; SELECT count() FROM ${1}_2 FORMAT Null;
        SYSTEM ENABLE FAILPOINT smt_load_new_part_pause; $3; SYSTEM WAIT FAILPOINT smt_load_new_part_pause PAUSE"
}

function finish()
{
    sql "SYSTEM DISABLE FAILPOINT smt_load_new_part_pause"
}

start a "a later insert waits for an earlier one" "$(insert a_1 2)"
sql "$(insert a_1 3)"
wait_for_parts a_2 3
show a_1 "the replica with the inserts"
show a_2 "the other one"
sql "SYSTEM DISABLE FAILPOINT smt_load_new_part_pause"
wait_for_rows a_2 3000
show a_2 "when all is loaded"
finish

start b "all parts of an insert become visible at once" "INSERT INTO b_1 SELECT 2 + number % 3, number, hex(sipHash128(number)) FROM numbers(3000)"
wait_for_parts b_2 4
show b_2 before
sql "SYSTEM DISABLE FAILPOINT smt_load_new_part_pause"
for _ in {1..600}; do
    rows=$(sql "SELECT count() FROM b_2 WHERE length(s) = 32")
    [[ $rows == 1000 ]] || break
done
echo "$rows"
finish

start c "an own insert" "$(insert c_1 2)"
show c_2 before
sql "$(insert c_2 3)"
show c_2 after
finish

start d "an own insert that is a duplicate" "INSERT INTO d_1 SETTINGS insert_deduplication_token = 'x' SELECT 2, number, hex(sipHash128(number)) FROM numbers(1000)"
show d_2 before
sql "INSERT INTO d_2 SETTINGS insert_deduplication_token = 'x' SELECT 2, number, hex(sipHash128(number)) FROM numbers(1000)"
show d_2 after
finish

start e "SYSTEM SYNC REPLICA" "$(insert e_1 2)"
show e_2 before
sql "SYSTEM SYNC REPLICA e_2"
show e_2 after
finish

start f "select_sequential_consistency" "$(insert f_1 2)"
show f_2 before
sql "SELECT count() FROM f_2 WHERE length(s) = 32 SETTINGS select_sequential_consistency = 1"
finish

start g "INSERT SELECT" "$(insert g_1 2)"
show g_2 before
sql "CREATE TABLE g_copy (p UInt8) ENGINE = Memory; INSERT INTO g_copy SELECT p FROM g_2 WHERE length(s) = 32; SELECT count() FROM g_copy"
finish

start h "a merge of the new part" "$(insert h_1 2)"
sql "INSERT INTO h_1 SELECT 2, number, hex(sipHash128(number)) FROM numbers(1000)"
wait_for_parts h_2 3
show h_2 before
sql "OPTIMIZE TABLE h_1 PARTITION 2 FINAL"
wait_for_parts h_2 2
show h_2 after
finish

start i "a merge of other parts" "$(insert i_1 2)"
sql "OPTIMIZE TABLE i_1 PARTITION 1 FINAL"
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'i_2' AND active AND level > 0") == 1 ]] && break
    sleep 0.1
done
show i_2 after
finish

start j "DROP PARTITION" "$(insert j_1 2)"
show j_2 before
sql "ALTER TABLE j_1 DROP PARTITION 1"
wait_for_parts j_2 1
show j_2 after
finish

start k "ALTER" "$(insert k_1 2)"
show k_2 before
sql "ALTER TABLE k_1 ADD COLUMN x UInt8"
for _ in {1..600}; do
    [[ $(sql "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'k_2' AND name = 'x'") == 1 ]] && break
    sleep 0.1
done
show k_2 after
finish

start o "REPLACE PARTITION FROM the table" "$(insert o_1 2)"
sql "$(create o_copy 600000)"
sql "ALTER TABLE o_copy_2 REPLACE PARTITION 2 FROM o_2"
show o_copy_2 "the copy"
show o_2 after
finish

start p "MOVE PARTITION TO TABLE" "$(insert p_1 2)"
sql "$(create p_other 600000)"
sql "ALTER TABLE p_2 MOVE PARTITION 2 TO TABLE p_other_2"
show p_other_2 "the other table"
show p_2 after
finish

start q "OPTIMIZE on the replica that waits" "$(insert q_1 2)"
sql "INSERT INTO q_1 SELECT 2, number, hex(sipHash128(number)) FROM numbers(1000)"
wait_for_parts q_2 3
show q_2 before
sql "OPTIMIZE TABLE q_2 PARTITION 2 FINAL"
show q_2 after
finish

start r "a later insert that is not delayed, because the setting was turned off meanwhile" "$(insert r_1 2)"
show r_2 before
sql "ALTER TABLE r_2 MODIFY SETTING shared_merge_tree_max_loading_delay_ms = 0"
sql "$(insert r_1 3)"
wait_for_parts r_2 3
show r_2 after
finish

# Half of the rows have expired, and the merge removes them. Without the insert, nobody has seen the table like that.
expired_half="TTL toDateTime(if(k < 500, 946684800, 4102444800))"
start s "a merge that removes expired rows" "$(insert s_1 2)" "$expired_half"
show s_2 before
sql "OPTIMIZE TABLE s_1 PARTITION 1 FINAL"
wait_for_rows s_2 1500
show s_2 after
finish

start t "a merge that removes expired values, but no rows" "$(insert t_1 2)" "" "$expired_half"
show t_2 before
sql "OPTIMIZE TABLE t_1 PARTITION 1 FINAL"
wait_for_rows t_2 1500
show t_2 after
finish

echo "-- the loading fails"
sql "$(create l 600000) SELECT count() FROM l_2; SYSTEM ENABLE FAILPOINT smt_load_new_part_fail; $(insert l_1 1)"
wait_for_rows l_2 1000
show l_2 after
sql "SYSTEM DISABLE FAILPOINT smt_load_new_part_fail"

echo "-- the time is over"
events="SELECT sum(value) FROM system.events WHERE event = 'SharedMergeTreeInsertsShownBeforeLoaded'"
events_before=$(sql "$events")
sql "$(create m 300) SELECT count() FROM m_2; SYSTEM ENABLE FAILPOINT smt_load_new_part_pause; $(insert m_1 1); SYSTEM WAIT FAILPOINT smt_load_new_part_pause PAUSE"
wait_for_rows m_2 1000
echo "inserts that were not loaded: $(( $(sql "$events") - events_before ))"
sql "SYSTEM DISABLE FAILPOINT smt_load_new_part_pause"

echo "-- the setting is off"
sql "$(create n 0) SELECT count() FROM n_2; SYSTEM ENABLE FAILPOINT smt_load_new_part_pause; $(insert n_1 1)"
wait_for_parts n_2 1
show n_2 after
