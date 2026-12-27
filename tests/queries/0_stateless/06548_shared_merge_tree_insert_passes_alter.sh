#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `ALTER` with a mutation gets its block number before it is committed. An insert can get a higher number and be committed first, with the
# old structure. By its number the mutation is not for that part, but it needs it all the same: a renamed column would be read as defaults as
# soon as the mutation is forgotten, and a column that was dropped and added again would get its old values back. If the insert creates a new
# partition, the mutation has no number there at all.
# The tables are not dropped at the end: the merge gate compares them with the object storage after the test.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 \
        --alter_sync "${sync:-0}" --mutations_sync "${sync:-0}" -q "$1" 2>&1
}

function disable_failpoints()
{
    for name in smt_mutation_pause_before_commit smt_forget_done_mutations_early; do sql "SYSTEM DISABLE FAILPOINT $name"; done
}
trap disable_failpoints EXIT

function wait_for()
{
    for _ in {1..600}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# The replicas $1_1 and $1_2 with a part from before the `ALTER` $2 and one that is inserted between its block number and its commit. The keys
# of the second one begin with $3.
function create()
{
    for i in 1 2; do
        sql "CREATE TABLE $1_$i (k UInt64, a UInt64) ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_DATABASE/$1', '$i') ORDER BY k PARTITION BY intDiv(k, 10)
            SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, finished_mutations_to_keep = 0"
    done
    sql "INSERT INTO $1_1 SELECT number, number + 100 FROM numbers(3)"
    sql "SYSTEM ENABLE FAILPOINT smt_mutation_pause_before_commit"
    sql "ALTER TABLE $1_1 $2" &
    sql "SYSTEM WAIT FAILPOINT smt_mutation_pause_before_commit PAUSE"
    sql "INSERT INTO $1_2 SELECT number, number + 100 FROM numbers(${3:-3}, 3)"
    sql "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"
    wait
    sql "SYSTEM SYNC REPLICA $1_2"
    sql "SELECT 'parts to do', length(parts_to_do_names), is_done FROM system.mutations WHERE database = currentDatabase() AND table = '$1_1'"
}

function start()
{
    for i in 1 2; do sql "ALTER TABLE $1_$i MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"; done
}

function wait_until_forgotten()
{
    sql "SYSTEM ENABLE FAILPOINT smt_forget_done_mutations_early"
    for i in 1 2; do wait_for "SELECT count() = 0 FROM system.mutations WHERE database = currentDatabase() AND table = '$1_$i'"; done
    sql "SYSTEM DISABLE FAILPOINT smt_forget_done_mutations_early"
}

echo "-- RENAME COLUMN"
create renamed "RENAME COLUMN a TO b"
sql "SELECT 'before', groupArray((k, b)) FROM (SELECT * FROM renamed_1 ORDER BY k)"
start renamed
wait_until_forgotten renamed
for i in 1 2; do sql "SELECT 'after', groupArray((k, b)) FROM (SELECT * FROM renamed_$i ORDER BY k)"; done

echo "-- DROP COLUMN and ADD COLUMN"
create added "DROP COLUMN a"
start added
sync=2 sql "ALTER TABLE added_1 ADD COLUMN a UInt64 DEFAULT 7"
sql "SELECT 'before', groupArray((k, a)) FROM (SELECT * FROM added_1 ORDER BY k)"
wait_until_forgotten added
for i in 1 2; do sql "SELECT 'after', groupArray((k, a)) FROM (SELECT * FROM added_$i ORDER BY k)"; done

echo "-- a new partition"
create partition "RENAME COLUMN a TO b" 10
sql "SELECT 'before', groupArray((k, b)) FROM (SELECT * FROM partition_1 ORDER BY k)"
start partition
wait_until_forgotten partition
for i in 1 2; do sql "SELECT 'after', groupArray((k, b)) FROM (SELECT * FROM partition_$i ORDER BY k)"; done

echo "-- the next mutation"
create next "RENAME COLUMN a TO b"
start next
sync=2 sql "ALTER TABLE next_1 UPDATE b = b + 1000 WHERE 1"
wait_until_forgotten next
for i in 1 2; do sql "SELECT 'after', groupArray((k, b)) FROM (SELECT * FROM next_$i ORDER BY k)"; done

for table in renamed added partition next; do for i in 1 2; do sql "SYSTEM STOP MERGES ${table}_$i"; done; done
