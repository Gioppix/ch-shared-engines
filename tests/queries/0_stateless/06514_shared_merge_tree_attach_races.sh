#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --allow_drop_detached 1 --alter_partition_verbose_result 1 --select_sequential_consistency 1 -q "$1" 2>&1
}

function cleanup()
{
    sql "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op; SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op;
        SYSTEM DISABLE FAILPOINT smt_drop_partition_in_small_chunks; SYSTEM DISABLE FAILPOINT smt_write_manifest_fail" > /dev/null
}
trap cleanup EXIT

function show()
{
    sql "SELECT k, _part FROM r2 ORDER BY k"
    sql "SELECT 'detached', name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'r2' ORDER BY name"
}

for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
            cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
for i in 0 1 2 3 4; do sql "INSERT INTO r1 VALUES ($i)"; done

echo "-- in several transactions"
sql "SYSTEM ENABLE FAILPOINT smt_drop_partition_in_small_chunks"
sql "ALTER TABLE r1 DETACH PARTITION ALL"
sql "SYSTEM DISABLE FAILPOINT smt_drop_partition_in_small_chunks"
show
sql "SELECT countSubstrings(value, 'detach: ') FROM system.zookeeper WHERE path = '$path/log' AND value LIKE '%type: detach%' ORDER BY name"

echo "-- the request is lost"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
sql "ALTER TABLE r1 ATTACH PART 'all_0_0_0' FORMAT TSV" | cut -f 1-4
show

echo "-- the reply is lost"
sql "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
sql "ALTER TABLE r1 ATTACH PART 'all_1_1_0' FORMAT TSV" | cut -f 1-4
show

echo "-- the manifest cannot be written, and the part stays detached"
sql "SYSTEM ENABLE FAILPOINT smt_write_manifest_fail"
sql "ALTER TABLE r1 ATTACH PART 'all_2_2_0'" | grep -o -m1 "FAULT_INJECTED"
sql "SYSTEM DISABLE FAILPOINT smt_write_manifest_fail"
show

echo "-- each part is attached only once, whoever is faster"
for i in 1 2 1 2; do sql "ALTER TABLE r$i ATTACH PARTITION ALL" > /dev/null & done
wait
sql "SELECT groupArray(k) FROM (SELECT k FROM r1 ORDER BY k)"
sql "SELECT count() FROM system.detached_parts WHERE database = currentDatabase()"
