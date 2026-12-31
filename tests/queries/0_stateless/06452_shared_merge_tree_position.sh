#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: with `old_parts_lifetime = 160`, a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_position_write_lose_reply;
    "
}
trap disable_failpoints EXIT

# A replica writes to Keeper how far it has applied the log. A write whose reply is lost must not stop the ones after it.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 -q "$1" 2>&1
}

function wait_for_position()
{
    local epoch
    epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '1'")
    for _ in {1..120}; do
        if [ "$(sql "SELECT extract(value, 'applied: ([0-9-]*)') FROM system.zookeeper WHERE path = '$path/epochs/$epoch' AND name = 'position'")" == "$1" ]; then
            echo "$1"
            return
        fi
        sleep 0.5
    done
    echo "timeout: the position is not $1"
}

# Each part is one object, because the merge gate compares the number of objects. With recovery, the join would have an entry of its own.
sql "CREATE TABLE t (k UInt64) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_recovery_period_seconds = 0, shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
        old_parts_lifetime = 160"
wait_for_position 0

sql "SYSTEM ENABLE FAILPOINT smt_position_write_lose_reply"
sql "INSERT INTO t VALUES (1)"
wait_for_position 1
sql "SELECT count() FROM t"

sql "INSERT INTO t VALUES (2)"
wait_for_position 2
sql "SELECT count() FROM t SETTINGS select_sequential_consistency = 1"
