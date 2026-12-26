#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: uses failpoints that would hit the insert of another test
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_insert_pause_after_commit;
    "
}
trap disable_failpoints EXIT

# The position of a replica stays below an insert that does not know its outcome yet, because the reply of Keeper was lost. This is
# also so if the server has already applied its entry. Later the position has to go on, even if nothing else happens in the table.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function get_position()
{
    local epoch
    epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/$1/members' AND name = '1'")
    sql "SELECT extract(value, 'applied: ([0-9-]*)') FROM system.zookeeper WHERE path = '$path/$1/epochs/$epoch' AND name = 'position'"
}

function wait_for_position()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(get_position "$1") == "$2" ]] && return
        sleep 0.1
    done
    echo "timeout: the position of $1 is not $2"
}

function create()
{
    sql "CREATE TABLE $1 (k UInt64) ENGINE = SharedMergeTree('$path/$1', '1') ORDER BY k SETTINGS storage_policy = 's3_cache'"
}

create t
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "SYSTEM ENABLE FAILPOINT smt_insert_pause_after_commit"
sql "INSERT INTO t VALUES (1)" &
sql "SYSTEM WAIT FAILPOINT smt_insert_pause_after_commit PAUSE"
sql "SYSTEM SYNC REPLICA t"
sql "SELECT 'applied', count() FROM t"

# The other table is younger. So when it writes its position, the first one has already had its turn.
create other
sql "INSERT INTO other VALUES (1)"
wait_for_position other 1
echo "the insert is still running $(get_position t)"

sql "SYSTEM DISABLE FAILPOINT smt_insert_pause_after_commit"
wait
wait_for_position t 1
echo "the insert has ended $(get_position t)"
