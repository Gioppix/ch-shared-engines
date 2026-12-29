#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A lightweight UPDATE after a mutation that still waits. The patch covers what the mutation writes, so the UPDATE has to read its result.

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"' EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --enable_lightweight_update 1 --mutations_sync 0 --alter_sync 0 -q "$1"
}

function get_error()
{
    sql "$1" 2>&1 | grep -o -m1 "SUPPORT_IS_DISABLED" || echo "no error: $1"
}

# No mutation and no merge runs until `run_mutations`.
function create()
{
    sql "CREATE TABLE $1 (k UInt64, n UInt64, m UInt64 MATERIALIZED n * 2, d DateTime DEFAULT '2020-01-01 00:00:00') ENGINE = SharedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$1', '1') ORDER BY k
        SETTINGS storage_policy = 's3_cache', enable_block_number_column = 1, enable_block_offset_column = 1, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
    sql "INSERT INTO $1 (k, n) SELECT number, 1 FROM numbers(4)"
}

function run_mutations()
{
    sql "ALTER TABLE $1 MODIFY SETTING shared_merge_tree_disable_merges_and_mutations_assignment = 0"
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1' AND NOT is_done") == 0 ]] && return
        sleep 0.1
    done
    echo "timeout: mutations of $1"
}

function show()
{
    sql "SELECT groupArray((k, n, m)) FROM (SELECT k, n, m FROM $1 ORDER BY k) SETTINGS apply_mutations_on_fly = ${2:-0}"
}

echo "-- an UPDATE between two mutations, and one after them"
create chain
sql "ALTER TABLE chain UPDATE n = n + 1 WHERE 1"
sql "UPDATE chain SET n = n * 10 WHERE k < 2"
sql "ALTER TABLE chain UPDATE n = n + 5 WHERE 1"
sql "UPDATE chain SET n = m * 10 WHERE k = 0"
show chain 1
run_mutations chain
show chain

echo "-- a DELETE by the new value, and one by the old value"
create deleted
sql "ALTER TABLE deleted UPDATE n = 5 WHERE k = 1"
sql "DELETE FROM deleted WHERE n = 5 SETTINGS lightweight_delete_mode = 'lightweight_update_force'"
sql "ALTER TABLE deleted UPDATE n = 6 WHERE k = 2"
sql "DELETE FROM deleted WHERE n = 1 AND k = 2 SETTINGS lightweight_delete_mode = 'lightweight_update_force'"
run_mutations deleted
show deleted

echo "-- the settings of the user do not matter"
create settings
sql "UPDATE settings SET n = n + 1 WHERE 1 SETTINGS apply_patch_parts = 0, apply_mutations_on_fly = 0"
sql "UPDATE settings SET n = n + 1 WHERE 1 SETTINGS apply_patch_parts = 0, apply_mutations_on_fly = 0"
show settings

echo "-- a mutation that cannot be applied while reading"
create refused
sql "ALTER TABLE refused UPDATE n = rand() % 10 WHERE 1 SETTINGS allow_nondeterministic_mutations = 1"
get_error "UPDATE refused SET n = n + 1 WHERE 1"
sql "KILL MUTATION WHERE database = currentDatabase() AND table = 'refused' FORMAT Null"
sql "ALTER TABLE refused MATERIALIZE COLUMN m"
get_error "UPDATE refused SET n = m WHERE 1"
run_mutations refused
sql "UPDATE refused SET n = m WHERE 1"
show refused
sql "SYSTEM STOP MERGES refused"
sql "ALTER TABLE refused MODIFY COLUMN n UInt64 TTL d + INTERVAL 1 DAY"
get_error "UPDATE refused SET d = d + n WHERE 1"

create cleared
sql "ALTER TABLE cleared CLEAR COLUMN n"
get_error "UPDATE cleared SET d = d + m WHERE 1"
run_mutations cleared
sql "UPDATE cleared SET d = d + m WHERE 1"
sql "SELECT DISTINCT n, m, d FROM cleared"

echo "-- a mutation that has the lower number and is committed later"
create late
sql "SYSTEM ENABLE FAILPOINT smt_mutation_pause_before_commit"
sql "ALTER TABLE late UPDATE n = n + 1 WHERE 1" &
timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT smt_mutation_pause_before_commit PAUSE" || echo "timeout: mutation"
sql "UPDATE late SET n = n * 10 WHERE 1 SETTINGS update_sequential_consistency = 0" &
update=$!
for _ in {1..30}; do
    kill -0 "$update" 2>/dev/null || break
    sleep 0.1
done
kill -0 "$update" 2>/dev/null && echo "the update waits"
sql "SYSTEM DISABLE FAILPOINT smt_mutation_pause_before_commit"
wait
run_mutations late
show late

for table in chain deleted settings refused cleared late; do sql "SYSTEM STOP MERGES $table"; done
