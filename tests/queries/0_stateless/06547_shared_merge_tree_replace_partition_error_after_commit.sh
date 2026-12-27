#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A statement has committed its new parts, and then it fails. They are parts of the table by now, so this replica must not discard them.

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --select_sequential_consistency 1 -q "$1" 2>&1
}

function show()
{
    for i in 1 2; do
        sql "SELECT 'replica $i', count(), sum(k), uniqExact(_part) FROM r$i SETTINGS enable_filesystem_cache = 0"
        sql "SELECT 'active', count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'r$i' AND active"
    done
}

function fail_after_commit()
{
    sql "SYSTEM ENABLE FAILPOINT smt_partition_fail_after_acknowledge"
    sql "$1" | grep -o -m1 "FAULT_INJECTED" || echo "did not fail: $1"
    sql "SYSTEM DISABLE FAILPOINT smt_partition_fail_after_acknowledge"
    show
}
trap 'sql "SYSTEM DISABLE FAILPOINT smt_partition_fail_after_acknowledge" > /dev/null' EXIT

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
for i in 1 2; do
    sql "CREATE TABLE r$i (k UInt64) ENGINE = SharedMergeTree('$path', '$i') PARTITION BY intDiv(k, 100) ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1"
done
sql "CREATE TABLE source (k UInt64) ENGINE = MergeTree PARTITION BY intDiv(k, 100) ORDER BY k SETTINGS storage_policy = 's3_cache'"
sql "SYSTEM STOP MERGES source"
for i in 1 2 3; do sql "INSERT INTO source SELECT 10 * $i + number FROM numbers(10)"; done
sql "INSERT INTO r1 VALUES (1000)"

echo "-- ATTACH PARTITION FROM"
fail_after_commit "ALTER TABLE r1 ATTACH PARTITION 0 FROM source"
echo "-- REPLACE PARTITION"
fail_after_commit "ALTER TABLE r1 REPLACE PARTITION 0 FROM source"
echo "-- INSERT"
sql "INSERT INTO r1 VALUES (2000)"
show

sql "DROP TABLE source SYNC"
# `SYNC` does not wait until the objects are deleted, and the audit would find them.
sql "SYSTEM WAIT BLOBS CLEANUP 's3_cache'"
