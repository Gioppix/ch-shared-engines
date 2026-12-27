#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: needs S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The rows of a repeated insert are not inserted again as long as they are in the table.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 "${@:2}" -q "$1"
}

# Each part is one object, so that the test can count the uploads.
function create()
{
    sql "CREATE TABLE $1 (p UInt8, k UInt64) ENGINE = SharedMergeTree('$path/$2', '$1') PARTITION BY p ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0 ${3:-}"
}

echo "-- a repeated insert is not uploaded again, on any replica, and the next query on this replica sees the rows"
create t1 t
create t2 t
sql "INSERT INTO t1 VALUES (1, 1), (2, 2)"
sql "INSERT INTO t1 VALUES (1, 1), (2, 2)"
sql "INSERT INTO t2 VALUES (1, 1), (2, 2)"
sql "SELECT * FROM t2 ORDER BY ALL"
sql "SYSTEM FLUSH LOGS part_log, query_log"
sql "SELECT table, errorCodeToName(error) AS name, partition_id, rows, length(deduplication_block_ids)
    FROM system.part_log WHERE database = currentDatabase() AND event_type = 'NewPart' ORDER BY table, name = 'OK' DESC, partition_id"
sql "SELECT ProfileEvents['S3PutObject'], ProfileEvents['DuplicatedInsertedBlocks']
    FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query_kind = 'Insert'
    ORDER BY event_time_microseconds"

echo "-- a token from the client counts instead of the rows"
sql "INSERT INTO t1 VALUES (3, 1)" --insert_deduplication_token a
sql "INSERT INTO t2 VALUES (3, 2)" --insert_deduplication_token a
sql "INSERT INTO t2 VALUES (3, 1)" --insert_deduplication_token b
sql "SELECT k, count() FROM t2 WHERE p = 3 GROUP BY k"

echo "-- switched off for the insert, and for the table"
sql "INSERT INTO t1 VALUES (1, 1)" --deduplicate_insert disable
sql "SELECT count() FROM t1 WHERE p = 1"
create off off ", replicated_deduplication_window = 0"
sql "INSERT INTO off VALUES (1, 1)"
sql "INSERT INTO off VALUES (1, 1)"
sql "SELECT count() FROM off"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/off/deduplication_hashes'"

echo "-- an async insert has a token for each query, and only the rows of the known ones are removed"
create a a
function insert_async()
{
    local values
    for values in "$@"; do
        sql "INSERT INTO a VALUES $values" --async_insert 1 --wait_for_async_insert 0 --async_insert_use_adaptive_busy_timeout 0 \
            --async_insert_busy_timeout_max_ms 600000
    done
    sql "SYSTEM FLUSH ASYNC INSERT QUEUE a"
}
insert_async "(1, 1)"
insert_async "(1, 1)" "(1, 2), (2, 3)" "(1, 4)" "(1, 4)"
sql "SELECT * FROM a ORDER BY ALL"
# A normal insert has the same token.
sql "INSERT INTO a VALUES (1, 4)"
sql "SELECT count() FROM a"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/a/deduplication_hashes'"

echo "-- a statement has removed the rows, so the next insert replaces the token, and the one after it is a duplicate again"
create v v
sql "INSERT INTO v VALUES (1, 1)"
function get_token()
{
    sql "SELECT ${1:-czxid} FROM system.zookeeper WHERE path = '$path/v/deduplication_hashes'"
}
token=$(get_token)
# No statement does this yet. Here the part itself stays, so the range has to go again before the audit.
numbers=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/v/block_numbers' AND name = '1'" --format TSVRaw)
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/v/block_numbers/1' '$numbers
void: 0	0
'"
sql "INSERT INTO v VALUES (1, 1)"
sql "INSERT INTO v VALUES (1, 1)"
sql "SELECT count() FROM v"
[[ $(get_token) != "$token" ]] && get_token "extract(value, 'block: ([0-9]+)')"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/v/block_numbers/1' '$numbers
'"

echo "-- the tokens go together with the table"
create gone gone
# The token is a copy, because this version keeps the objects of a dropped table, and the merge gate compares them with the tables.
token=$(sql "SELECT min(name) FROM system.zookeeper WHERE path = '$path/a/deduplication_hashes'")
value=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/a/deduplication_hashes' AND name = '$token'" --format TSVRaw)
$CLICKHOUSE_KEEPER_CLIENT -q "create '$path/gone/deduplication_hashes/$token' '$value
'"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path/gone/deduplication_hashes'"
sql "DROP TABLE gone SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'gone'"
