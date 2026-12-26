#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3 and failpoints
# no-parallel: failpoints
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# To delete the objects of one entry of the log takes longer than a replica waits before it takes the lease of another one away. If
# the holder did not renew the lease, both replicas would begin the entry again and again.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 120))
    while ((SECONDS < end)); do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
            cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, old_parts_lifetime = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
# One object for each part. One object needs 0.3 seconds, and a lease ends after 1.5 seconds.
sql "INSERT INTO r1 SELECT number FROM numbers(30) SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1, max_insert_threads = 1"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/parts'"
sql "SYSTEM ENABLE FAILPOINT smt_slow_deletion_of_objects"
sql "OPTIMIZE TABLE r1 SETTINGS optimize_throw_if_noop = 1"
wait_for "SELECT countIf(value LIKE '%type: merge%') = 0 FROM system.zookeeper WHERE path = '$path/log'"
sql "SYSTEM DISABLE FAILPOINT smt_slow_deletion_of_objects"
sql "SELECT value LIKE '%uid%' FROM system.zookeeper WHERE path = '$path' AND name = 'cleaning'"
sql "SELECT count(), sum(k) FROM r2 SETTINGS enable_filesystem_cache = 0"
