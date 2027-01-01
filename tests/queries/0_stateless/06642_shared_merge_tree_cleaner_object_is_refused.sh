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

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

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

# Ten merges, each has removed two parts. The newest entry always stays, so another one follows. Sets the variables for the table.
function make_garbage()
{
    table=$1
    sql "CREATE TABLE $table (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/$table', '1') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', min_bytes_for_full_part_storage = '$2', min_rows_for_full_part_storage = 0,
            shared_merge_tree_disable_merges_and_mutations_assignment = 1, shared_merge_tree_sweep_period = 0,
            old_parts_lifetime = 0, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
    garbage="system.shared_merge_tree_garbage WHERE database = currentDatabase() AND table = '$table'"
    merges="countIf(value LIKE '%type: merge%') FROM system.zookeeper WHERE path = '$path/$table/log'"
    list="SELECT arraySort(extractAll(value, 'uid: ([0-9a-z-]+)')) FROM system.zookeeper WHERE path = '$path/$table' AND name = 'cleaning'"
    sql "SYSTEM STOP CLEANUP $table"
    sql "INSERT INTO $table SELECT number % 10, number FROM numbers(100)"
    sql "INSERT INTO $table SELECT number % 10, number FROM numbers(100, 100)"
    sql "OPTIMIZE TABLE $table FINAL"
    sql "INSERT INTO $table VALUES (100, 0)"
    wait_for "SELECT count() = 20 AND countIf(state != 'ready') = 0 FROM $garbage"
}

function finish()
{
    wait_for "SELECT count() = 0 FROM $garbage"
    sql "SELECT 'the list is empty', empty(($list))"
    sql "SELECT count(), sum(k) FROM $table SETTINGS enable_filesystem_cache = 0"
}

echo "-- one object is refused"
# Each part has several objects.
make_garbage refused 0
incarnation=$(sql "SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path/refused' AND name LIKE 'table-%'")
url=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)'), '/', extract(value, 'prefix: ([^\\n]*)'), '/')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables' AND name = '$incarnation'" | sed -E 's|([^:])/+|\1/|g')
sql "SELECT 'several objects for each part', min(own_blobs) > 2 FROM $garbage"
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_first_object_is_refused"
sql "SYSTEM START CLEANUP refused"
wait_for "SELECT $merges"
sql "SELECT 'entries', $merges"
sql "SELECT 'parts', count() FROM $garbage"
sql "SELECT 'they are in the list', ($list) = (SELECT arraySort(groupArray(uid)) FROM $garbage)"
# The last object of a part can be its manifest, which names the others.
sql "SELECT 'only their last objects are left', count(), countIf(toUInt64(_file) = own_blobs - 1)
    FROM (SELECT _path, _file FROM s3('${url}*/$incarnation/*/*/*', 'clickhouse', 'clickhouse', 'One', 'x UInt8')) AS objects
    INNER JOIN (SELECT uid, own_blobs FROM $garbage) AS parts ON parts.uid = arrayStringConcat(arraySlice(splitByChar('/', _path), -3, 2), '-')"
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_first_object_is_refused"
finish

echo "-- each request for the objects of several entries fails"
# One object for each part.
make_garbage failed 1T
sql "SYSTEM ENABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"
sql "SYSTEM START CLEANUP failed"
finish
sql "SYSTEM DISABLE FAILPOINT smt_cleaner_request_for_many_objects_fails"
