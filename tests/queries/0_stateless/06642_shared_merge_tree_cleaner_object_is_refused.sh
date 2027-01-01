#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel, long
# no-fasttest: needs S3
# no-parallel: failpoints
# long: a replica writes its position every 10 to 20 seconds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The cleaner deletes the objects of many entries of the log in one request. If the object storage does not delete one of them, only the entry
# of this object may stay, and it has to stay. If the request fails as a whole each time, the entries have to go one by one.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function wait_for()
{
    local end=$((SECONDS + 180))
    until [[ $(sql "$1") == 1 ]]; do
        ((SECONDS < end)) || { echo "timeout: $1"; break; }
        sleep 0.5
    done
}

trap 'sql "SYSTEM DISABLE FAILPOINT smt_cleaner_first_object_is_refused; SYSTEM DISABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"' EXIT

# One object for each part.
sql "CREATE TABLE t (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path', '1') PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0,
        shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
        old_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
garbage="system.shared_merge_tree_garbage WHERE database = currentDatabase() AND table = 't'"
merges="countIf(value LIKE '%type: merge%') FROM system.zookeeper WHERE path = '$path/log'"
list="SELECT arraySort(extractAll(value, 'uid: ([0-9a-z-]+)')) FROM system.zookeeper WHERE path = '$path' AND name = 'cleaning'"

# At least ten merges, each has removed one or two parts. The newest entry always stays, so another one follows.
function make_garbage()
{
    sql "SYSTEM STOP CLEANUP t"
    sql "INSERT INTO t SELECT number % 10 + $1, number FROM numbers(100)"
    sql "INSERT INTO t SELECT number % 10 + $1, number FROM numbers(100, 100)"
    sql "OPTIMIZE TABLE t FINAL SETTINGS optimize_skip_merged_partitions = 1"
    sql "INSERT INTO t VALUES (100, $1)"
    wait_for "SELECT count() >= 20 AND countIf(state != 'ready') = 0 FROM $garbage"
}

echo "-- one object is refused"
make_garbage 0
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_first_object_is_refused"
sql "SYSTEM START CLEANUP t"
wait_for "SELECT $merges" 1
sql "SELECT 'entries', $merges"
sql "SELECT 'its parts are in the list', ($list) = (SELECT arraySort(groupArray(uid)) FROM $garbage)"
sql "SELECT 'parts', count() FROM $garbage"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_first_object_is_refused"
wait_for "SELECT count() = 0 FROM $garbage"
sql "SELECT 'the list is empty', empty(($list))"

echo "-- each request for the objects of several entries fails"
make_garbage 20
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"
sql "SYSTEM START CLEANUP t"
wait_for "SELECT count() = 0 FROM $garbage"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"
sql "SELECT 'the list is empty', empty(($list))"

sql "SELECT count(), sum(k) FROM t SETTINGS enable_filesystem_cache = 0"
