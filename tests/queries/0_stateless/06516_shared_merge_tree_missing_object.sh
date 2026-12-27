#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_select_pause_before_read;
        SYSTEM DISABLE FAILPOINT smt_epoch_status_fail;
        SYSTEM DISABLE FAILPOINT smt_explain_missing_object_fail;
        SYSTEM DISABLE FAILPOINT smt_session_pause;
    "
}
trap disable_failpoints EXIT

# A query that finds an object missing says why: either nobody had to keep it for this replica any more, or data is lost.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 -q "$1" 2>&1
}

function wait_for()
{
    for _ in {1..300}; do
        [[ $(sql "$1") == 1 ]] && return
        sleep 0.1
    done
    echo "timeout: $1"
}

# Reads from the object storage and not from a cache.
function query()
{
    sql "SYSTEM DROP MARK CACHE; SYSTEM DROP PRIMARY INDEX CACHE; SYSTEM DROP INDEX MARK CACHE; SYSTEM DROP STATISTICS CACHE"
    sql "$1 SETTINGS enable_filesystem_cache = 0, use_query_condition_cache = 0, use_statistics = ${2:-0}, use_skip_indexes_on_data_read = ${3:-0}"
}

# The error, if the message contains the reason, the part and its object.
function check()
{
    local output=$1 text
    for text in "$2" "$part" "$key"; do
        [[ "$output" == *"$text"* ]] || { echo "no '$text' in: $output"; return; }
    done
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1
}

function close_epoch()
{
    local epoch record
    epoch=$(sql "SELECT extract(value, 'epoch: ([0-9a-f]*)') FROM system.zookeeper WHERE path = '$path/members' AND name = '$1'")
    record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/closed_epochs' LIMIT 1")
    $CLICKHOUSE_KEEPER_CLIENT -q "create '$path/closed_epochs/$epoch' '$record'; rmr '$path/epochs/$epoch'"
}

for replica in 1 2; do
    # Each part is one object.
    sql "CREATE TABLE r$replica (p UInt8, k UInt64, v UInt64 STATISTICS(minmax), s String MATERIALIZED toString(v),
            INDEX i v TYPE minmax, INDEX t s TYPE text(tokenizer = 'splitByNonAlpha')) ENGINE = SharedReplacingMergeTree('$path', '$replica')
        PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, index_granularity = 100,
            min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0, min_bytes_for_wide_part = 0"
done
# Closes an epoch in the ordinary way, and `close_epoch` copies its record.
sql "DETACH TABLE r1"
sql "ATTACH TABLE r1"
sql "INSERT INTO r1 SELECT 1, number, number FROM numbers(1000)"
sql "INSERT INTO r1 SELECT 2, number, number FROM numbers(1000)"
sql "SYSTEM SYNC REPLICA r2"

root=$(sql "SELECT concat(extract(value, 'endpoint: ([^\\n]*)'), '/', extract(value, 'bucket: ([^\\n]*)')), extract(value, 'prefix: ([^\\n]*)')
    FROM system.zookeeper WHERE path = '/clickhouse/shared_merge_tree/tables'
        AND name = (SELECT substring(name, 7) FROM system.zookeeper WHERE path = '$path' AND name LIKE 'table-%') FORMAT TSV")
bucket=$(cut -f 1 <<< "$root" | sed -E 's|([^:])/+|\1/|g; s|/$||')
prefix=$(cut -f 2 <<< "$root" | sed -E 's|^/+||; s|/+$||')

# The object of the part of a partition
function find_object()
{
    local uid
    part=$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active AND partition = '$1'")
    uid=$(sql "SELECT extract(value, 'uid: ([0-9a-z-]+)') FROM system.zookeeper WHERE path = '$path/parts' AND name = '$part'")
    key=$(sql "SELECT substring(_path, position(_path, '/') + 1) FROM s3('$bucket/$prefix/**', 'clickhouse', 'clickhouse', 'One')
        WHERE position(_path, '/${uid/-//}/') > 0")
    object="s3('$bucket/$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')"
    content=$(sql "SELECT base64Encode(data) FROM $object")
}

function delete_object()
{
    curl --silent --show-error --fail --request DELETE --user clickhouse:clickhouse --aws-sigv4 "aws:amz:us-east-1:s3" "$bucket/$key"
}

function restore_object()
{
    sql "INSERT INTO FUNCTION $object SELECT base64Decode('$content') SETTINGS s3_truncate_on_insert = 1"
}

find_object 1
delete_object

echo "-- the epoch is open: the data, the primary key, a skip index on its own and with the data, statistics"
open="is open, so nobody was allowed to delete it"
check "$(query "SELECT sum(v) FROM r2 WHERE p = 1")" "$open"
check "$(query "EXPLAIN indexes = 1 SELECT sum(v) FROM r2 WHERE p = 1 AND k < 500")" "$open"
check "$(query "EXPLAIN indexes = 1 SELECT sum(k) FROM r2 WHERE p = 1 AND v < 500")" "$open"
check "$(query "SELECT sum(k) FROM r2 WHERE p = 1 AND v < 500" 0 1)" "$open"
check "$(query "EXPLAIN SELECT sum(k) FROM r2 WHERE p = 1 AND v < 500 AND k != 7" 1)" "$open"

echo "-- others that load the primary key: FINAL, the smallest key, reading in order"
check "$(query "SELECT sum(v) FROM r2 FINAL")" "$open"
check "$(query "SELECT min(k), max(k) FROM r2")" "$open"
check "$(query "SELECT v FROM r2 WHERE p = 1 ORDER BY k LIMIT 1")" "$open"

echo "-- CHECK TABLE reports the part"
# It reads through the cache.
sql "SYSTEM DROP FILESYSTEM CACHE"
output=$(sql "CHECK TABLE r2 PARTITION 1 SETTINGS check_query_single_value_result = 0")
cut -f 1,2 <<< "$output"
check "$output" "$open"

echo "-- the table functions that read files of the parts"
check "$(query "SELECT sum(k) FROM mergeTreeIndex(currentDatabase(), r2)")" "$open"
check "$(query "SELECT max(\`v.mark\`) FROM mergeTreeIndex(currentDatabase(), r2, with_marks = true)")" "$open"
check "$(query "SELECT max(token) FROM mergeTreeTextIndex(currentDatabase(), r2, t)")" "$open"
check "$(query "SELECT codec_block_counts FROM mergeTreeCodecBlockCounts(currentDatabase(), r2)")" "$open"

echo "-- Keeper does not answer"
sql "SYSTEM ENABLE FAILPOINT smt_epoch_status_fail"
check "$(query "SELECT sum(v) FROM r2 WHERE p = 1")" "It is not known whether"
sql "SYSTEM DISABLE FAILPOINT smt_epoch_status_fail"

echo "-- the part is opened, and at first even the explanation fails"
sql "SYSTEM ENABLE FAILPOINT smt_explain_missing_object_fail"
sql "DETACH TABLE r2"
# Otherwise the part can be opened without the object.
sql "SYSTEM DROP FILESYSTEM CACHE"
sql "ATTACH TABLE r2"
output=$(query "SELECT sum(v) FROM r2 WHERE p = 1")
grep -oE "Injected failure while a missing object is explained" <<< "$output" | head -n 1
[[ "$output" == *"While executing"* ]] && echo "the query has read the part"
sql "SYSTEM DISABLE FAILPOINT smt_explain_missing_object_fail"
for _ in {1..300}; do
    output=$(query "SELECT sum(v) FROM r2 WHERE p = 1")
    [[ "$output" == *"Injected failure"* ]] || break
    sleep 0.1
done
check "$output" "$open"
[[ "$output" == *"While executing"* ]] && echo "the query has read the part"

echo "-- the part is neither removed nor called broken: with the object, it can be read again"
restore_object
wait_for "SELECT count() == 1000 FROM r2 WHERE p = 1"
query "SELECT sum(v) FROM r2 WHERE p = 1"

function start_paused_query()
{
    sql "SYSTEM ENABLE FAILPOINT smt_select_pause_before_read"
    query "SELECT sum(v) FROM r2 WHERE p = $1" > "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out" &
    sql "SYSTEM WAIT FAILPOINT smt_select_pause_before_read PAUSE"
}

function finish_paused_query()
{
    sql "SYSTEM DISABLE FAILPOINT smt_select_pause_before_read"
    wait
    check "$(cat "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out")" "$1"
    rm "$CLICKHOUSE_TMP/$CLICKHOUSE_DATABASE.out"
}

echo "-- the epoch was closed during the query, and the server has not noticed it"
start_paused_query 1
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
close_epoch 2
delete_object
finish_paused_query "of the replica was closed"
# The part can be good, so it is not reported as broken.
sql "SYSTEM DROP FILESYSTEM CACHE"
check "$(sql "CHECK TABLE r2 PARTITION 1 SETTINGS check_query_single_value_result = 0")" "of the replica was closed"
restore_object
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for "SELECT count() == 1000 FROM r2 WHERE p = 1"

echo "-- the replica has joined again during the query, and the part was dropped before that"
find_object 2
start_paused_query 2
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
close_epoch 2
sql "ALTER TABLE r1 DROP PARTITION 2"
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for "SELECT count() == 1000 FROM r2"
delete_object
finish_paused_query "the replica has joined the table again since the query began"
restore_object
sql "SELECT count() FROM r1"

echo "-- CHECK TABLE and a missing object of a projection"
path="/clickhouse/tables/$CLICKHOUSE_DATABASE/c"
sql "CREATE TABLE c (k UInt64, v UInt64, PROJECTION pr (SELECT k, v ORDER BY v)) ENGINE = SharedMergeTree('$path', '1') ORDER BY k
    SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1,
        min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
sql "DETACH TABLE c"
sql "ATTACH TABLE c"
sql "INSERT INTO c SELECT number, number FROM numbers(10)"
part=$(sql "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'c' AND active")
key="$prefix/$(sql "SELECT extract(value, 'blob: ([^\t]*)\t[0-9]+\t[^\n]*pr.proj') FROM system.zookeeper WHERE path = '$path/parts' AND name = '$part'")"
object="s3('$bucket/$key', 'clickhouse', 'clickhouse', 'RawBLOB', 'data String')"
content=$(sql "SELECT base64Encode(data) FROM $object")
delete_object

function check_table()
{
    sql "SYSTEM DROP FILESYSTEM CACHE"
    sql "CHECK TABLE c SETTINGS check_query_single_value_result = 0"
}

output=$(check_table)
cut -f 1,2 <<< "$output"
check "$output" "broken projection"
sql "SYSTEM ENABLE FAILPOINT smt_session_pause"
close_epoch 1
check "$(check_table)" "of the replica was closed"
restore_object
sql "SYSTEM DISABLE FAILPOINT smt_session_pause"
wait_for "SELECT count() == 10 FROM c"
check_table | cut -f 1,2
