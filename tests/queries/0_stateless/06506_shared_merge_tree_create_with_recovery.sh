#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-parallel
# no-fasttest: needs S3
# no-parallel: enables failpoints, which work for all tables of the server

# The client also prints log messages of the server, and one of them can name another error than the statement.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function disable_failpoints()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT smt_create_table_leaves_recovery_starting;
        SYSTEM DISABLE FAILPOINT smt_create_table_throw_before_recovery_is_on;
        SYSTEM DISABLE FAILPOINT smt_create_table_throw_before_recovery_starts;
    "
}
trap disable_failpoints EXIT

# A table that is created with `shared_merge_tree_recovery_period_seconds` has its first state in the object storage before anybody
# can insert. Each inserted part says there which tokens it has, and which object is which file.
# The tables with rows are not dropped at the end: the merge gate checks the objects after the test.

path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"
recovery="shared_merge_tree_recovery_period_seconds = 30"

function sql()
{
    $CLICKHOUSE_CLIENT --insert_keeper_fault_injection_probability 0 --async_insert 0 -q "$1" 2>&1
}

function create()
{
    local name=$1 table=$2 replica=$3 settings=${4:-}
    sql "CREATE TABLE $name (k UInt64, v UInt64, PROJECTION p (SELECT v, k ORDER BY v))
        ENGINE = SharedMergeTree('$path/$table', '$replica') ORDER BY k
        SETTINGS storage_policy = 's3_cache', cleanup_delay_period = 1000000, max_cleanup_delay_period = 1000000, shared_merge_tree_disable_merges_and_mutations_assignment = 1${settings:+, $settings}"
}

function expect()
{
    local error=$1
    shift
    local output
    output=$("$@" 2>&1)
    grep -oE "\([A-Z_]{4,}\)" <<< "$output" | tail -n 1 | grep -xF "($error)" || echo "expected $error, got: $output"
}

# The features, and the state of the recovery without the id of the first entry.
function show_state()
{
    sql "SELECT name, replaceRegexpAll(replaceRegexpOne(value, 'id: [0-9a-f]{32}-f0', 'id: <create>'), '\n', ' ')
        FROM system.zookeeper WHERE path = '$path/$1' AND name IN ('format', 'recovery') ORDER BY name"
}

function count_nodes()
{
    sql "SELECT count() FROM system.zookeeper WHERE path = '$path/$1/$2'"
}

echo "-- by default"
create by_default by_default 1
show_state by_default
# An older `compatibility` in the profile of the server must not turn it off for all tables.
$CLICKHOUSE_LOCAL --compatibility 26.8 -q "SELECT value FROM system.replicated_merge_tree_settings WHERE name = 'shared_merge_tree_recovery_period_seconds'"

echo "-- without recovery"
create without without 1 "shared_merge_tree_recovery_period_seconds = 0"
show_state without

echo "-- with the setting: it is on before the replica joins"
create t1 t 1 "$recovery"
show_state t
create t2 t 2 "$recovery"

echo "-- the table decides, not the setting of a replica"
create t3 t 3
create without_2 without 2
show_state without
sql "SELECT count() FROM system.replicas WHERE database = currentDatabase() AND zookeeper_path = '$path/t' AND NOT is_readonly"
expect BAD_ARGUMENTS create t4 t 4 "shared_merge_tree_recovery_period_seconds = 0"
expect BAD_ARGUMENTS create t4 without 4 "$recovery"
expect SUPPORT_IS_DISABLED sql "ALTER TABLE t1 MODIFY SETTING shared_merge_tree_recovery_period_seconds = 0"
expect SUPPORT_IS_DISABLED sql "ALTER TABLE t1 RESET SETTING shared_merge_tree_recovery_period_seconds"
expect SUPPORT_IS_DISABLED sql "ALTER TABLE without MODIFY SETTING shared_merge_tree_recovery_period_seconds = 30"

echo "-- a restart"
sql "DETACH TABLE t1; ATTACH TABLE t1; SYSTEM RESTART REPLICA t2; SELECT count() FROM t1"

echo "-- CREATE fails before the first state counts, and before the table knows of it: nobody has joined, and the next one goes on"
for step in starts is_on; do
    # Only an older version creates the table before its first state is there.
    sql "SYSTEM ENABLE FAILPOINT smt_create_table_leaves_recovery_starting"
    sql "SYSTEM ENABLE FAILPOINT smt_create_table_throw_before_recovery_$step"
    expect FAULT_INJECTED create "broken_$step" "broken_$step" 1 "$recovery"
    show_state "broken_$step"
    count_nodes "broken_$step" members
    count_nodes "broken_$step" epochs
    # Another replica finishes it.
    create "broken_$step" "broken_$step" 2 "$recovery"
    show_state "broken_$step"
    sql "INSERT INTO broken_$step VALUES (1, 1); SELECT * FROM broken_$step"
done

echo "-- such a table can also be dropped"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_leaves_recovery_starting"
sql "SYSTEM ENABLE FAILPOINT smt_create_table_throw_before_recovery_starts"
expect FAULT_INJECTED create short_lived short_lived 1 "$recovery"
create short_lived short_lived 1 "$recovery"
sql "DROP TABLE short_lived SYNC"
sql "SELECT count() FROM system.zookeeper WHERE path = '$path' AND name = 'short_lived'"

echo "-- tokens and manifests of inserted parts: full storage, packed storage, not deduplicated"
create full full 1 "$recovery, min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
    shared_merge_tree_max_bytes_of_small_files_in_log = 100000"
create packed packed 1 "$recovery, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
create packed_without packed_without 1 "shared_merge_tree_recovery_period_seconds = 0, min_bytes_for_full_part_storage = '1T', min_rows_for_full_part_storage = 0"
for table in full packed packed_without; do
    sql "INSERT INTO $table VALUES (1, 1), (2, 2)"
    # A duplicate of it, and a part without a token.
    sql "INSERT INTO $table VALUES (1, 1), (2, 2)"
    sql "INSERT INTO $table SETTINGS deduplicate_insert = 'disable' VALUES (3, 3)"
    sql "SELECT '$table', count(), sum(k) FROM $table"
done
# The log entry of a part with full storage contains the manifest, and the manifest contains the small files. So the token of the
# first insert is there twice.
sql "SELECT position(value, 'insert_tokens.txt') > 0, countSubstrings(value, 'token: ')
    FROM system.zookeeper WHERE path = '$path/full/log' AND value LIKE '%type: insert%' ORDER BY name"
# A packed part with a projection has two archives. The third object is its manifest, which its record does not name.
for table in packed packed_without; do
    sql "SELECT '$table', groupArray(extract(value, 'own blobs: ([0-9]+)')), sum(value LIKE '%\nmanifest: %')
        FROM system.zookeeper WHERE path = '$path/$table/parts'"
done
sql "CHECK TABLE packed SETTINGS check_query_single_value_result = 1"
sql "CHECK TABLE full SETTINGS check_query_single_value_result = 1"
