#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: failpoints

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Whoever writes a part puts a hash of its metadata into the record of the part, for all kinds of parts and projections. The merge
# gate compares the hashes with the objects after the test, so the tables are not dropped at the end.

path="/clickhouse/tables/$CLICKHOUSE_DATABASE"

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_wrong_metadata_hash;
        SYSTEM DISABLE FAILPOINT smt_updater_pause;
    "
}
trap disable_failpoints EXIT

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 --optimize_throw_if_noop 1 -q "$1" 2>&1
}

function expect()
{
    local error=$1 output
    output=$(sql "$2")
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

function create()
{
    sql "CREATE TABLE $1$2 (k UInt64, s String, PROJECTION p (SELECT s, count() GROUP BY s))
        ENGINE = SharedMergeTree('$path/$1', '$2') ORDER BY k
        SETTINGS storage_policy = 's3_cache', shared_merge_tree_disable_merges_and_mutations_assignment = 1, min_rows_for_full_part_storage = 0,
            min_rows_for_wide_part = 0, $3"
}

echo "-- parts of inserts and merges, opened by another replica"
function check()
{
    local table=$1 settings=$2
    for replica in 1 2; do create "$table" $replica "$settings"; done
    for i in 1 2; do sql "INSERT INTO ${table}1 SELECT number, toString(number % 10) FROM numbers(20000) SETTINGS max_block_size = 65536, max_insert_block_size = 65536"; done
    sql "SYSTEM SYNC REPLICA ${table}2"
    sql "SELECT '$table', count(), sum(k), uniqExact(s), uniqExact(_part) FROM ${table}2"
    sql "OPTIMIZE TABLE ${table}1 PARTITION tuple()"
    sql "SYSTEM SYNC REPLICA ${table}2"
    sql "SELECT '$table', count(), sum(k), uniqExact(s), uniqExact(_part) FROM ${table}2"
    sql "SELECT count() FROM mergeTreeProjection(currentDatabase(), ${table}2, p)"
}
packed="min_bytes_for_full_part_storage = '1T'"
check compact "$packed, min_bytes_for_wide_part = '1T'"
check wide "$packed, min_bytes_for_wide_part = 0"
# Files are in a temporary file before the archive is written.
check spilled "$packed, min_bytes_for_wide_part = 0, max_bytes_to_buffer_for_packed_part = 1"
check no_copies "$packed, min_bytes_for_wide_part = 0, shared_merge_tree_max_bytes_of_small_files_in_log = 0"
check full "min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0"

echo "-- a hash that is wrong is found before the part gets into the log"
function count_entries()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/compact/log'"
}
before=$(count_entries)
sql "SYSTEM ENABLE FAILPOINT smt_wrong_metadata_hash"
expect CORRUPTED_DATA "INSERT INTO compact1 SELECT number, 'a' FROM numbers(10)"
sql "SELECT $(count_entries) - $before"
sql "INSERT INTO compact1 SELECT number, 'a' FROM numbers(10)"
sql "SYSTEM ENABLE FAILPOINT smt_wrong_metadata_hash"
expect CORRUPTED_DATA "OPTIMIZE TABLE compact1 PARTITION tuple()"
sql "SELECT $(count_entries) - $before"
sql "OPTIMIZE TABLE compact1 PARTITION tuple()"
sql "SELECT count(), sum(k), uniqExact(_part) FROM compact1"

echo "-- a damaged copy in a log entry stops nobody"
for replica in 1 2; do create copy $replica "$packed, min_bytes_for_wide_part = '1T'"; done
sql "SYSTEM ENABLE FAILPOINT smt_updater_pause"
sql "INSERT INTO copy1 SELECT number, toString(number % 10) FROM numbers(1000)"
entry=$(sql "SELECT max(name) FROM system.zookeeper WHERE path = '$path/copy/log'")
record=$(sql "SELECT value FROM system.zookeeper WHERE path = '$path/copy/log' AND name = '$entry'")
changed=${record/columns format version: 1/columns format version: 7}
[[ "$changed" != "$record" ]] || echo "the entry has no small files"
$CLICKHOUSE_KEEPER_CLIENT -q "set '$path/copy/log/$entry' '$changed'"
sql "SYSTEM DISABLE FAILPOINT smt_updater_pause"
sql "SYSTEM SYNC REPLICA copy2"
sql "SELECT count(), sum(k), uniqExact(s) FROM copy2"
create copy 3 "$packed, min_bytes_for_wide_part = '1T'"
sql "SELECT count(), sum(k), uniqExact(s) FROM copy3"
for replica in 1 2 3; do sql "DROP TABLE copy$replica SYNC"; done
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'copy'"
